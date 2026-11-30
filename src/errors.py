from typing import Any, Callable
from fastapi.requests import Request
from fastapi.exceptions import RequestValidationError
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.responses import JSONResponse
from fastapi import FastAPI, status
from sqlalchemy.exc import SQLAlchemyError, TimeoutError as PoolTimeout

class BooklyException(Exception):
    """This is the base class for all bookly errors"""

    pass


class InvalidToken(BooklyException):
    """User has provided an invalid or expired token"""

    pass


class RevokedToken(BooklyException):
    """User has provided a token that has been revoked"""

    pass


class AccessTokenRequired(BooklyException):
    """User has provided a refresh token when an access token is needed"""

    pass


class RefreshTokenRequired(BooklyException):
    """User has provided an access token when a refresh token is needed"""

    pass


class UserAlreadyExists(BooklyException):
    """User has provided an email for a user who exists during sign up."""

    pass


class InvalidEmailToken(BooklyException):
    pass


class VerificationUnavailable(BooklyException):
    pass


class InvalidCredentials(BooklyException):
    """User has provided wrong email or password during log in."""

    pass


class AuthenticationRateLimited(BooklyException):
    def __init__(self, retry_after: int):
        self.retry_after = retry_after


class AuthenticationUnavailable(BooklyException):
    pass


class PasswordMismatch(BooklyException):
    pass


class InsufficientPermission(BooklyException):
    """User does not have the neccessary permissions to perform an action."""

    pass


class BookNotFound(BooklyException):
    """Book Not found"""

    pass


class BookAlreadyExists(BooklyException):
    """Book edition with same ISBN already exists."""

    pass


class BookDetailUnavailable(BooklyException):
    pass


class BookHasListings(BooklyException):
    pass


class ListingNotFound(BooklyException):
    pass


class ListingAlreadyActive(BooklyException):
    pass


class ListingInactive(BooklyException):
    pass


class InsufficientStock(BooklyException):
    pass


class StockLimitExceeded(BooklyException):
    pass


class IdempotencyConflict(BooklyException):
    pass


class SelfPurchase(BooklyException):
    pass


class OrderNotFound(BooklyException):
    pass


class OrderStateConflict(BooklyException):
    pass


class InvalidPaymentSignature(BooklyException):
    pass


class SimulatedPaymentUnavailable(BooklyException):
    pass


class OrderExpired(BooklyException):
    pass


class PaymentAmountMismatch(BooklyException):
    pass


class PaymentTxnConflict(BooklyException):
    pass


class ReviewNotFound(BooklyException):
    pass


class TagNotFound(BooklyException):
    """Tag Not found"""

    pass


class TagAlreadyExists(BooklyException):
    """Tag already exists"""

    pass


class UserNotFound(BooklyException):
    """User Not found"""

    pass


class AccountNotVerified(Exception):
    """Account not yet verified"""
    pass

def create_exception_handler(
    status_code: int, initial_detail: Any, *, authentication_challenge: str = "Bearer",
) -> Callable[[Request, Exception], JSONResponse]:

    async def exception_handler(request: Request, exc: BooklyException):

        headers = {"WWW-Authenticate": authentication_challenge} if status_code == 401 else None
        return JSONResponse(content=initial_detail, status_code=status_code, headers=headers)

    return exception_handler


def register_all_errors(app: FastAPI):
    @app.exception_handler(AuthenticationRateLimited)
    async def auth_rate_limited(request: Request, exc: AuthenticationRateLimited):
        return JSONResponse(
            {"message": "Too many authentication requests", "error_code": "auth_rate_limited"},
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            headers={"Retry-After": str(exc.retry_after), "Cache-Control": "no-store"},
        )

    @app.exception_handler(RequestValidationError)
    async def validation_error(request: Request, exc: RequestValidationError):
        if not request.url.path.startswith("/api/v1/auth/"):
            return await request_validation_exception_handler(request, exc)
        detail = [
            {key: error[key] for key in ("type", "loc", "msg")}
            for error in exc.errors()
        ]
        return JSONResponse({"detail": detail}, status_code=422)

    app.add_exception_handler(
        AuthenticationUnavailable,
        create_exception_handler(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            initial_detail={
                "message": "Authentication temporarily unavailable",
                "error_code": "authentication_unavailable",
            },
        ),
    )
    app.add_exception_handler(
        PasswordMismatch,
        create_exception_handler(
            status_code=status.HTTP_400_BAD_REQUEST,
            initial_detail={
                "message": "Passwords do not match",
                "error_code": "password_mismatch",
                "detail": "Passwords do not match",
            },
        ),
    )

    app.add_exception_handler(
        UserAlreadyExists,
        create_exception_handler(
            status_code=status.HTTP_409_CONFLICT,
            initial_detail={
                "message": "Email or username already exists",
                "error_code": "user_exists",
            },
        ),
    )

    app.add_exception_handler(
        InvalidEmailToken,
        create_exception_handler(
            status_code=status.HTTP_400_BAD_REQUEST,
            initial_detail={"message": "Invalid or expired email link", "error_code": "invalid_email_token"},
        ),
    )
    app.add_exception_handler(
        VerificationUnavailable,
        create_exception_handler(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            initial_detail={
                "message": "Email queue unavailable. Retry the email request.",
                "error_code": "verification_unavailable",
            },
        ),
    )
    app.add_exception_handler(
        UserNotFound,
        create_exception_handler(
            status_code=status.HTTP_404_NOT_FOUND,
            initial_detail={
                "message": "User not found",
                "error_code": "user_not_found",
            },
        ),
    )
    @app.exception_handler(BookDetailUnavailable)
    async def detail_unavailable(request, exc):
        return JSONResponse(
            status_code=503, headers={"Retry-After": "1", "Cache-Control": "no-store"},
            content={"message": "Book details temporarily unavailable", "error_code": "book_detail_unavailable"},
        )

    app.add_exception_handler(
        BookNotFound,
        create_exception_handler(
            status_code=status.HTTP_404_NOT_FOUND,
            initial_detail={
                "message": "Book not found",
                "error_code": "book_not_found",
            },
        ),
    )
    app.add_exception_handler(
        BookAlreadyExists,
        create_exception_handler(
            status_code=status.HTTP_409_CONFLICT,
            initial_detail={
                "message": "Book with this ISBN already exists",
                "error_code": "book_exists",
            },
        ),
    )
    app.add_exception_handler(
        InvalidCredentials,
        create_exception_handler(
            status_code=status.HTTP_401_UNAUTHORIZED,
            initial_detail={
                "message": "Invalid Email Or Password",
                "error_code": "invalid_email_or_password",
            },
        ),
    )
    app.add_exception_handler(
        InvalidToken,
        create_exception_handler(
            status_code=status.HTTP_401_UNAUTHORIZED,
            initial_detail={
                "message": "Token is invalid Or expired",
                "resolution": "Please get new token",
                "error_code": "invalid_token",
            },
        ),
    )
    app.add_exception_handler(
        RevokedToken,
        create_exception_handler(
            status_code=status.HTTP_401_UNAUTHORIZED,
            initial_detail={
                "message": "Token is invalid or has been revoked",
                "resolution": "Please get new token",
                "error_code": "token_revoked",
            },
        ),
    )
    app.add_exception_handler(
        AccessTokenRequired,
        create_exception_handler(
            status_code=status.HTTP_401_UNAUTHORIZED,
            initial_detail={
                "message": "Please provide a valid access token",
                "resolution": "Please get an access token",
                "error_code": "access_token_required",
            },
        ),
    )
    app.add_exception_handler(
        RefreshTokenRequired,
        create_exception_handler(
            status_code=status.HTTP_401_UNAUTHORIZED,
            initial_detail={
                "message": "Please provide a valid refresh token",
                "resolution": "Please get an refresh token",
                "error_code": "refresh_token_required",
            },
        ),
    )
    app.add_exception_handler(
        InsufficientPermission,
        create_exception_handler(
            status_code=status.HTTP_403_FORBIDDEN,
            initial_detail={
                "message": "You do not have enough permissions to perform this action",
                "error_code": "insufficient_permissions",
            },
        ),
    )
    app.add_exception_handler(
        BookHasListings,
        create_exception_handler(
            status_code=status.HTTP_409_CONFLICT,
            initial_detail={"message": "Book is referenced by a listing", "error_code": "book_has_listings"},
        ),
    )
    app.add_exception_handler(
        ListingNotFound,
        create_exception_handler(
            status_code=status.HTTP_404_NOT_FOUND,
            initial_detail={"message": "Listing not found", "error_code": "listing_not_found"},
        ),
    )
    app.add_exception_handler(
        ListingAlreadyActive,
        create_exception_handler(
            status_code=status.HTTP_409_CONFLICT,
            initial_detail={
                "message": "Seller already has an active listing for this book",
                "error_code": "listing_already_active",
            },
        ),
    )
    app.add_exception_handler(
        ListingInactive,
        create_exception_handler(
            status_code=status.HTTP_409_CONFLICT,
            initial_detail={"message": "Listing is inactive", "error_code": "listing_inactive"},
        ),
    )
    app.add_exception_handler(
        InsufficientStock,
        create_exception_handler(
            status_code=status.HTTP_409_CONFLICT,
            initial_detail={"message": "Not enough available stock", "error_code": "insufficient_stock"},
        ),
    )
    app.add_exception_handler(
        StockLimitExceeded,
        create_exception_handler(
            status_code=status.HTTP_409_CONFLICT,
            initial_detail={"message": "Stock limit exceeded", "error_code": "stock_limit_exceeded"},
        ),
    )
    app.add_exception_handler(
        IdempotencyConflict,
        create_exception_handler(
            status_code=status.HTTP_409_CONFLICT,
            initial_detail={
                "message": "Idempotency key was used for a different order",
                "error_code": "idempotency_conflict",
            },
        ),
    )
    app.add_exception_handler(
        SelfPurchase,
        create_exception_handler(
            status_code=status.HTTP_403_FORBIDDEN,
            initial_detail={"message": "Sellers cannot order their own listing", "error_code": "self_purchase"},
        ),
    )
    app.add_exception_handler(
        OrderNotFound,
        create_exception_handler(
            status_code=status.HTTP_404_NOT_FOUND,
            initial_detail={"message": "Order not found", "error_code": "order_not_found"},
        ),
    )
    app.add_exception_handler(
        OrderStateConflict,
        create_exception_handler(
            status_code=status.HTTP_409_CONFLICT,
            initial_detail={
                "message": "Order cannot be cancelled from its current status",
                "error_code": "order_state_conflict",
            },
        ),
    )
    app.add_exception_handler(
        InvalidPaymentSignature,
        create_exception_handler(
            401, {"message": "Invalid simulated payment signature", "error_code": "invalid_payment_signature"},
            authentication_challenge='HMAC realm="simulated-payment"',
        ),
    )
    app.add_exception_handler(
        SimulatedPaymentUnavailable,
        create_exception_handler(503, {"message": "Simulated payment is unavailable", "error_code": "simulated_payment_unavailable"}),
    )
    app.add_exception_handler(
        OrderExpired,
        create_exception_handler(409, {"message": "Order has expired", "error_code": "order_expired"}),
    )
    app.add_exception_handler(
        PaymentAmountMismatch,
        create_exception_handler(409, {"message": "Payment amount does not match order", "error_code": "payment_amount_mismatch"}),
    )
    app.add_exception_handler(
        PaymentTxnConflict,
        create_exception_handler(409, {"message": "Transaction ID was used for a different payment", "error_code": "payment_txn_conflict"}),
    )
    app.add_exception_handler(
        ReviewNotFound,
        create_exception_handler(
            status_code=status.HTTP_404_NOT_FOUND,
            initial_detail={"message": "Review not found", "error_code": "review_not_found"},
        ),
    )
    app.add_exception_handler(
        TagNotFound,
        create_exception_handler(
            status_code=status.HTTP_404_NOT_FOUND,
            initial_detail={"message": "Tag Not Found", "error_code": "tag_not_found"},
        ),
    )

    app.add_exception_handler(
        TagAlreadyExists,
        create_exception_handler(
            status_code=status.HTTP_409_CONFLICT,
            initial_detail={
                "message": "Tag Already exists",
                "error_code": "tag_exists",
            },
        ),
    )

    app.add_exception_handler(
        BookNotFound,
        create_exception_handler(
            status_code=status.HTTP_404_NOT_FOUND,
            initial_detail={
                "message": "Book Not Found",
                "error_code": "book_not_found",
            },
        ),
    )

    app.add_exception_handler(
        AccountNotVerified,
        create_exception_handler(
            status_code=status.HTTP_403_FORBIDDEN,
            initial_detail={
                "message": "Account Not verified",
                "error_code": "account_not_verified",
                "resolution":"Please check your email for verification details"
            },
        ),
    )

    @app.exception_handler(500)
    async def internal_server_error(request, exc):

        return JSONResponse(
            content={
                "message": "Oops! Something went wrong",
                "error_code": "server_error",
            },
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )


    @app.exception_handler(PoolTimeout)
    async def database_busy(request, exc):
        return JSONResponse(
            status_code=503, headers={"Retry-After": "1", "Cache-Control": "no-store"},
            content={"message": "Database temporarily busy", "error_code": "database_busy"},
        )

    @app.exception_handler(SQLAlchemyError)
    async def database__error(request, exc):
        return JSONResponse(
            content={
                "message": "Oops! Something went wrong",
                "error_code": "server_error",
            },
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )
