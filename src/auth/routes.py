from hmac import compare_digest
from html import escape

from fastapi import APIRouter, Depends, Request, status
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse
from kombu.exceptions import OperationalError
from redis.exceptions import RedisError
from sqlmodel.ext.asyncio.session import AsyncSession

from src.db.main import get_session
from src.db.models import User
from src.db.redis import consume_refresh_token, revoke_session

from .dependencies import (
    AccessTokenBearer,
    RefreshTokenBearer,
    RoleChecker,
    get_current_user,
    resolve_token_user,
)
from .rate_limit import enforce_rate_limit
from .schemas import (
    UserBooksModel,
    UserCreateModel,
    SignupResponse,
    UserLoginModel,
    EmailModel,
    PasswordResetRequestModel,
    ResendVerificationModel,
    PasswordResetConfirmModel,
)
from .service import UserService
from .utils import (
    TokenClaims,
    issue_session_tokens,
    credential_fingerprint,
    create_password_reset_token,
    decode_password_reset_token,
    verify_password,
    generate_passwd_hash,
    create_email_token,
    decode_email_token,
)
from src.errors import (
    AccountNotVerified,
    InvalidCredentials,
    InvalidEmailToken,
    PasswordMismatch,
    VerificationUnavailable,
)
from src.config import Config
from src.celery_tasks import send_email

auth_router = APIRouter()
user_service = UserService()
role_checker = RoleChecker(["admin", "user"])


# Bearer Token


@auth_router.post("/send_mail", dependencies=[Depends(RoleChecker(["admin"]))])
async def send_mail(emails: EmailModel, request: Request, actor: User = Depends(get_current_user)):
    await enforce_rate_limit(request, "send-mail", str(actor.uid), Config.AUTH_SEND_MAIL_RATE_LIMIT)
    emails = emails.addresses

    html = "<h1>Welcome to the app</h1>"
    subject = "Welcome to our app"

    await run_in_threadpool(enqueue_email, emails, subject, html)

    return {"message": "Email queued successfully"}


def enqueue_email(recipients: list[str], subject: str, body: str) -> None:
    try:
        send_email.delay(recipients, subject, body)
    except (OperationalError, RedisError, OSError):
        raise VerificationUnavailable() from None


def email_link(path: str, token: str) -> str:
    base_url = Config.PUBLIC_BASE_URL or f"http://{Config.DOMAIN}"
    return escape(f"{base_url.rstrip('/')}/api/v1/auth/{path}/{token}", quote=True)


def enqueue_verification(user: User) -> None:
    link = email_link("verify", create_email_token(user.uid, "verify"))
    enqueue_email([user.email.strip()], "Verify your email", f'<a href="{link}">Verify email</a>')


@auth_router.post("/signup", status_code=status.HTTP_201_CREATED, response_model=SignupResponse)
async def create_user_account(
    user_data: UserCreateModel, request: Request, session: AsyncSession = Depends(get_session)
):
    await enforce_rate_limit(request, "signup", user_data.email, Config.AUTH_SIGNUP_RATE_LIMIT)
    user = await user_service.create_user(user_data, session)
    await run_in_threadpool(enqueue_verification, user)
    return {"message": "Account created. Check your email to verify it.", "user": user}


@auth_router.post("/resend-verification")
async def resend_verification(
    login_data: ResendVerificationModel, request: Request, session: AsyncSession = Depends(get_session)
):
    await enforce_rate_limit(request, "resend", login_data.email, Config.AUTH_RESEND_RATE_LIMIT)
    user = await user_service.get_user_by_email(login_data.email, session)
    if user is None or not await run_in_threadpool(verify_password, login_data.password, user.password_hash):
        raise InvalidCredentials()
    if not user.is_verified:
        await run_in_threadpool(enqueue_verification, user)
    return {"message": "Verification requested if the account still needs it."}


@auth_router.get("/verify/{token}")
async def verify_user_account(token: str, session: AsyncSession = Depends(get_session)):
    user = await user_service.get_user_by_uid(decode_email_token(token, "verify"), session)
    if user is None:
        raise InvalidEmailToken()
    if not user.is_verified:
        await user_service.update_user(user, {"is_verified": True}, session)
    return {"message": "Account verified successfully"}


@auth_router.post("/login")
async def login_users(
    login_data: UserLoginModel, request: Request, session: AsyncSession = Depends(get_session),
):
    await enforce_rate_limit(request, "login", login_data.email, Config.AUTH_LOGIN_RATE_LIMIT)
    user = await user_service.get_user_by_email(login_data.email, session)
    if user is None or not await run_in_threadpool(verify_password, login_data.password, user.password_hash):
        raise InvalidCredentials()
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
    token: TokenClaims = Depends(RefreshTokenBearer()),
    session: AsyncSession = Depends(get_session),
):
    user = await resolve_token_user(token, session)
    await consume_refresh_token(token.jti, token.exp)
    return JSONResponse(issue_session_tokens(user, token), headers={"Cache-Control": "no-store"})


@auth_router.get("/me", response_model=UserBooksModel)
async def read_current_user(
    user: User = Depends(get_current_user), _: bool = Depends(role_checker)
):
    return user


@auth_router.get("/logout", deprecated=True)
@auth_router.post("/logout")
async def logout(
    token: TokenClaims = Depends(AccessTokenBearer()),
    session: AsyncSession = Depends(get_session),
):
    await resolve_token_user(token, session)
    await revoke_session(token.sid, token.session_exp)
    return JSONResponse({"message": "Logged out successfully"}, headers={"Cache-Control": "no-store"})


@auth_router.post("/password-reset-request")
async def password_reset_request(
    email_data: PasswordResetRequestModel, request: Request, session: AsyncSession = Depends(get_session)
):
    await enforce_rate_limit(request, "reset", email_data.email, Config.AUTH_RESET_RATE_LIMIT)
    user = await user_service.get_user_by_email(email_data.email, session)
    if user is not None:
        link = email_link("password-reset-confirm", create_password_reset_token(user))
        await run_in_threadpool(
            enqueue_email, [user.email.strip()], "Reset your password", f'<a href="{link}">Reset password</a>'
        )
    return {"message": "Please check your email for instructions to reset your password"}


@auth_router.post("/password-reset-confirm/{token}")
async def reset_account_password(
    token: str, passwords: PasswordResetConfirmModel, session: AsyncSession = Depends(get_session)
):
    if passwords.new_password != passwords.confirm_new_password:
        raise PasswordMismatch()
    claims = decode_password_reset_token(token)
    user = await user_service.get_user_by_uid(claims.uid, session, for_update=True)
    if user is None or not compare_digest(claims.credential, credential_fingerprint(user.password_hash)):
        raise InvalidEmailToken()
    await user_service.update_user(
        user, {"password_hash": await run_in_threadpool(generate_passwd_hash, passwords.new_password)}, session
    )
    return {"message": "Password reset successfully"}
