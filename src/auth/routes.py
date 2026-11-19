from datetime import datetime, timedelta
from html import escape

from fastapi import APIRouter, Depends, status
from fastapi.exceptions import HTTPException
from fastapi.responses import JSONResponse
from kombu.exceptions import OperationalError
from redis.exceptions import RedisError
from sqlmodel.ext.asyncio.session import AsyncSession

from src.db.main import get_session
from src.db.models import User
from src.db.redis import add_jti_to_blocklist

from .dependencies import (
    AccessTokenBearer,
    RefreshTokenBearer,
    RoleChecker,
    get_current_user,
)
from .schemas import (
    UserBooksModel,
    UserCreateModel,
    SignupResponse,
    UserLoginModel,
    EmailModel,
    PasswordResetRequestModel,
    PasswordResetConfirmModel,
)
from .service import UserService
from .utils import (
    create_access_token,
    verify_password,
    generate_passwd_hash,
    EmailTokenPurpose,
    create_email_token,
    decode_email_token,
)
from src.errors import InvalidCredentials, InvalidEmailToken, InvalidToken, VerificationUnavailable
from src.config import Config
from src.celery_tasks import send_email

auth_router = APIRouter()
user_service = UserService()
role_checker = RoleChecker(["admin", "user"])


REFRESH_TOKEN_EXPIRY = 2


# Bearer Token


@auth_router.post("/send_mail")
async def send_mail(emails: EmailModel):
    emails = emails.addresses

    html = "<h1>Welcome to the app</h1>"
    subject = "Welcome to our app"

    send_email.delay(emails, subject, html)

    return {"message": "Email sent successfully"}


def enqueue_email(recipients: list[str], subject: str, body: str) -> None:
    try:
        send_email.delay(recipients, subject, body)
    except (OperationalError, RedisError, OSError):
        raise VerificationUnavailable() from None


def email_link(path: str, user_uid, purpose: EmailTokenPurpose) -> str:
    base_url = Config.PUBLIC_BASE_URL or f"http://{Config.DOMAIN}"
    token = create_email_token(user_uid, purpose)
    return escape(f"{base_url.rstrip('/')}/api/v1/auth/{path}/{token}", quote=True)


def enqueue_verification(user: User) -> None:
    link = email_link("verify", user.uid, "verify")
    enqueue_email([user.email.strip().lower()], "Verify your email", f'<a href="{link}">Verify email</a>')


@auth_router.post("/signup", status_code=status.HTTP_201_CREATED, response_model=SignupResponse)
async def create_user_account(
    user_data: UserCreateModel, session: AsyncSession = Depends(get_session)
):
    user = await user_service.create_user(user_data, session)
    enqueue_verification(user)
    return {"message": "Account created. Check your email to verify it.", "user": user}


@auth_router.post("/resend-verification")
async def resend_verification(
    login_data: UserLoginModel, session: AsyncSession = Depends(get_session)
):
    user = await user_service.get_user_by_email(login_data.email, session)
    if user is None or not verify_password(login_data.password, user.password_hash):
        raise InvalidCredentials()
    if not user.is_verified:
        enqueue_verification(user)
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
    login_data: UserLoginModel, session: AsyncSession = Depends(get_session)
):
    email = login_data.email
    password = login_data.password

    user = await user_service.get_user_by_email(email, session)

    if user is not None:
        password_valid = verify_password(password, user.password_hash)

        if password_valid:
            access_token = create_access_token(
                user_data={
                    "email": user.email,
                    "user_uid": str(user.uid),
                    "role": user.role,
                }
            )

            refresh_token = create_access_token(
                user_data={"email": user.email, "user_uid": str(user.uid)},
                refresh=True,
                expiry=timedelta(days=REFRESH_TOKEN_EXPIRY),
            )

            return JSONResponse(
                content={
                    "message": "Login successful",
                    "access_token": access_token,
                    "refresh_token": refresh_token,
                    "user": {"email": user.email, "uid": str(user.uid)},
                }
            )

    raise InvalidCredentials()


@auth_router.get("/refresh_token")
async def get_new_access_token(token_details: dict = Depends(RefreshTokenBearer())):
    expiry_timestamp = token_details["exp"]

    if datetime.fromtimestamp(expiry_timestamp) > datetime.now():
        new_access_token = create_access_token(user_data=token_details["user"])

        return JSONResponse(content={"access_token": new_access_token})

    raise InvalidToken


@auth_router.get("/me", response_model=UserBooksModel)
async def get_current_user(
    user=Depends(get_current_user), _: bool = Depends(role_checker)
):
    return user


@auth_router.get("/logout")
async def revoke_token(token_details: dict = Depends(AccessTokenBearer())):
    jti = token_details["jti"]

    await add_jti_to_blocklist(jti)

    return JSONResponse(
        content={"message": "Logged Out Successfully"}, status_code=status.HTTP_200_OK
    )



@auth_router.post("/password-reset-request")
async def password_reset_request(
    email_data: PasswordResetRequestModel, session: AsyncSession = Depends(get_session)
):
    user = await user_service.get_user_by_email(email_data.email, session)
    if user is not None:
        link = email_link("password-reset-confirm", user.uid, "reset")
        enqueue_email([email_data.email], "Reset your password", f'<a href="{link}">Reset password</a>')
    return {"message": "Please check your email for instructions to reset your password"}


@auth_router.post("/password-reset-confirm/{token}")
async def reset_account_password(
    token: str, passwords: PasswordResetConfirmModel, session: AsyncSession = Depends(get_session)
):
    if passwords.new_password != passwords.confirm_new_password:
        raise HTTPException(status_code=400, detail="Passwords do not match")
    user = await user_service.get_user_by_uid(decode_email_token(token, "reset"), session)
    if user is None:
        raise InvalidEmailToken()
    await user_service.update_user(
        user, {"password_hash": generate_passwd_hash(passwords.new_password)}, session
    )
    return {"message": "Password reset successfully"}
