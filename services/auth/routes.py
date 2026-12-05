"""External HTTP routes for Auth Service (/api/v1/auth/*)."""

from __future__ import annotations

from hmac import compare_digest
from uuid import UUID

from fastapi import APIRouter, Depends, Request, status
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse
from kombu.exceptions import OperationalError
from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.auth_verify import (
    AuthenticatedActor,
    make_bearer_dependency,
)
from bt_common.errors import (
    AccountDisabled,
    AccountNotVerified,
    InsufficientPermission,
    InvalidCredentials,
    InvalidEmailToken,
    PasswordMismatch,
    VerificationUnavailable,
)

from .celery_tasks import send_email
from .config import get_settings
from .db import get_session
from .mail import email_link
from .schemas import (
    EmailModel,
    InternalUserStatusModel,
    PasswordResetConfirmModel,
    PasswordResetRequestModel,
    ResendVerificationModel,
    SignupResponse,
    UserBooksModel,
    UserCreateModel,
    UserLoginModel,
    UserSecurityUpdateModel,
)
from .security import (
    consume_refresh_token,
    create_password_reset_token,
    credential_fingerprint,
    decode_email_token,
    decode_password_reset_token,
    enforce_rate_limit,
    get_public_key_ring,
    get_state_verifier,
    issue_session_tokens,
    revoke_session,
    verify_password,
)
from .service import AuthService

auth_router = APIRouter()
auth_service = AuthService()

access_actor_dep = make_bearer_dependency(
    key_ring_provider=get_public_key_ring,
    state_verifier=get_state_verifier(),
    expected_use="access",
    require_verified=True,
)
refresh_actor_dep = make_bearer_dependency(
    key_ring_provider=get_public_key_ring,
    state_verifier=get_state_verifier(),
    expected_use="refresh",
    require_verified=True,
)


def enqueue_email(recipients: list[str], subject: str, body: str) -> None:
    try:
        send_email.delay(recipients, subject, body)
    except (OperationalError, RedisError, OSError):
        raise VerificationUnavailable() from None


@auth_router.post("/send_mail")
async def send_mail(
    emails: EmailModel,
    request: Request,
    actor: AuthenticatedActor = Depends(access_actor_dep),
    session: AsyncSession = Depends(get_session),
):
    user = await auth_service.resolve_live_user(actor.uid, actor.cred_ver, session)
    if user.role != "admin":
        raise InsufficientPermission()
    await enforce_rate_limit(request, "send-mail", str(user.uid), get_settings().AUTH_SEND_MAIL_RATE_LIMIT)
    html = "<h1>Welcome to the app</h1>"
    subject = "Welcome to our app"
    await run_in_threadpool(enqueue_email, emails.addresses, subject, html)
    return {"message": "Email queued successfully"}


@auth_router.post("/signup", status_code=status.HTTP_201_CREATED, response_model=SignupResponse)
async def create_user_account(
    user_data: UserCreateModel,
    request: Request,
    session: AsyncSession = Depends(get_session),
):
    await enforce_rate_limit(request, "signup", user_data.email, get_settings().AUTH_SIGNUP_RATE_LIMIT)
    user = await auth_service.create_user(user_data, session)
    return {"message": "Account created. Check your email to verify it.", "user": user}


@auth_router.post("/resend-verification")
async def resend_verification(
    login_data: ResendVerificationModel,
    request: Request,
    session: AsyncSession = Depends(get_session),
):
    await enforce_rate_limit(request, "resend", login_data.email, get_settings().AUTH_RESEND_RATE_LIMIT)
    user = await auth_service.get_user_by_email(login_data.email, session)
    if user is None or not await run_in_threadpool(verify_password, login_data.password, user.password_hash):
        raise InvalidCredentials()
    if not user.is_active:
        raise AccountDisabled()
    if not user.is_verified:
        await auth_service.resend_verification(user, session)
    return {"message": "Verification requested if the account still needs it."}


@auth_router.get("/verify/{token}")
async def verify_user_account(token: str, session: AsyncSession = Depends(get_session)):
    user = await auth_service.get_user_by_uid(decode_email_token(token, "verify"), session, for_update=True)
    if user is None:
        raise InvalidEmailToken()
    if not user.is_active:
        raise AccountDisabled()
    await auth_service.mark_verified(user, session)
    return {"message": "Account verified successfully"}


@auth_router.post("/login")
async def login_users(
    login_data: UserLoginModel,
    request: Request,
    session: AsyncSession = Depends(get_session),
):
    await enforce_rate_limit(request, "login", login_data.email, get_settings().AUTH_LOGIN_RATE_LIMIT)
    user = await auth_service.get_user_by_email(login_data.email, session)
    if user is None or not await run_in_threadpool(verify_password, login_data.password, user.password_hash):
        raise InvalidCredentials()
    if not user.is_active:
        raise AccountDisabled()
    if not user.is_verified:
        raise AccountNotVerified()
    return JSONResponse(
        content={
            "message": "Login successful",
            **issue_session_tokens(user),
            "user": {"email": user.email, "uid": str(user.uid)},
        },
        headers={"Cache-Control": "no-store"},
    )


@auth_router.get("/refresh_token", deprecated=True)
@auth_router.post("/refresh_token")
async def get_new_access_token(
    actor: AuthenticatedActor = Depends(refresh_actor_dep),
    session: AsyncSession = Depends(get_session),
):
    user = await auth_service.resolve_live_user(actor.uid, actor.cred_ver, session)
    await consume_refresh_token(actor.jti, actor.exp)
    from bt_common.auth_verify import AsymmetricTokenClaims

    previous = AsymmetricTokenClaims(
        sub=actor.uid,
        sid=actor.sid,
        jti=actor.jti,
        token_use="refresh",
        role=actor.role,
        is_verified=actor.is_verified,
        cred_ver=actor.cred_ver,
        iat=actor.iat,
        exp=actor.exp,
        session_exp=actor.session_exp,
        email=actor.email,
    )
    return JSONResponse(issue_session_tokens(user, previous), headers={"Cache-Control": "no-store"})


@auth_router.get("/me", response_model=UserBooksModel)
async def read_current_user(
    request: Request,
    actor: AuthenticatedActor = Depends(access_actor_dep),
    session: AsyncSession = Depends(get_session),
):
    user = await auth_service.resolve_live_user(actor.uid, actor.cred_ver, session)
    if user.role not in {"admin", "user"}:
        raise InsufficientPermission()
    catalog_client = request.app.state.catalog_client
    return await auth_service.load_profile_with_contributions(user, catalog_client)


@auth_router.get("/logout", deprecated=True)
@auth_router.post("/logout")
async def logout(
    actor: AuthenticatedActor = Depends(access_actor_dep),
    session: AsyncSession = Depends(get_session),
):
    await auth_service.resolve_live_user(actor.uid, actor.cred_ver, session)
    await revoke_session(actor.sid, actor.session_exp)
    return JSONResponse({"message": "Logged out successfully"}, headers={"Cache-Control": "no-store"})


@auth_router.post("/password-reset-request")
async def password_reset_request(
    email_data: PasswordResetRequestModel,
    request: Request,
    session: AsyncSession = Depends(get_session),
):
    await enforce_rate_limit(request, "reset", email_data.email, get_settings().AUTH_RESET_RATE_LIMIT)
    user = await auth_service.get_user_by_email(email_data.email, session)
    if user is not None and user.is_active:
        link = email_link("password-reset-confirm", create_password_reset_token(user))
        await run_in_threadpool(
            enqueue_email, [user.email.strip()], "Reset your password", f'<a href="{link}">Reset password</a>'
        )
    return {"message": "Please check your email for instructions to reset your password"}


@auth_router.post("/password-reset-confirm/{token}")
async def reset_account_password(
    token: str,
    passwords: PasswordResetConfirmModel,
    session: AsyncSession = Depends(get_session),
):
    if passwords.new_password != passwords.confirm_new_password:
        raise PasswordMismatch()
    claims = decode_password_reset_token(token)
    user = await auth_service.get_user_by_uid(claims.uid, session, for_update=True)
    if user is None or not user.is_active or not compare_digest(claims.credential, credential_fingerprint(user.password_hash)):
        raise InvalidEmailToken()
    await auth_service.reset_password(user, passwords.new_password, session)
    return {"message": "Password reset successfully"}


@auth_router.patch("/users/{user_uid}/security", response_model=InternalUserStatusModel)
async def update_user_security(
    user_uid: UUID,
    patch: UserSecurityUpdateModel,
    actor: AuthenticatedActor = Depends(access_actor_dep),
    session: AsyncSession = Depends(get_session),
):
    admin_user = await auth_service.resolve_live_user(actor.uid, actor.cred_ver, session)
    if admin_user.role != "admin":
        raise InsufficientPermission()
    updated = await auth_service.update_security_state(user_uid, patch, session)
    return InternalUserStatusModel.model_validate(updated)
