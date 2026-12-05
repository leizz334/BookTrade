"""Unified HTTP error envelope and FastAPI exception handlers for BT3 services."""

from typing import Any, Callable

from fastapi import FastAPI, status
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.requests import Request
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError, TimeoutError as PoolTimeout


class BooklyException(Exception):
    """Base class for BookTrade domain and gateway-facing exceptions."""


class InvalidToken(BooklyException):
    pass


class RevokedToken(BooklyException):
    pass


class AccessTokenRequired(BooklyException):
    pass


class RefreshTokenRequired(BooklyException):
    pass


class UserAlreadyExists(BooklyException):
    pass


class InvalidEmailToken(BooklyException):
    pass


class VerificationUnavailable(BooklyException):
    pass


class InvalidCredentials(BooklyException):
    pass


class AuthenticationRateLimited(BooklyException):
    def __init__(self, retry_after: int):
        self.retry_after = retry_after


class AuthenticationUnavailable(BooklyException):
    pass


class AccountNotVerified(BooklyException):
    pass


class AccountDisabled(BooklyException):
    pass


class PasswordMismatch(BooklyException):
    pass


class InsufficientPermission(BooklyException):
    pass


class BookNotFound(BooklyException):
    pass


class BookAlreadyExists(BooklyException):
    pass


class BookDetailUnavailable(BooklyException):
    pass


class BookHasListings(BooklyException):
    pass


class BookDeleting(BooklyException):
    pass


class CatalogBarrierUnavailable(BooklyException):
    pass


class UpstreamUnavailable(BooklyException):
    def __init__(self, message: str = "Dependent service temporarily unavailable", error_code: str = "service_unavailable"):
        self.message = message
        self.error_code = error_code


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
    pass


class TagAlreadyExists(BooklyException):
    pass


class UserNotFound(BooklyException):
    pass


def create_exception_handler(
    status_code: int,
    initial_detail: Any,
    *,
    authentication_challenge: str = "Bearer",
    extra_headers: dict[str, str] | None = None,
) -> Callable[[Request, Exception], JSONResponse]:
    async def exception_handler(request: Request, exc: BooklyException):
        headers = dict(extra_headers) if extra_headers else {}
        if status_code == status.HTTP_401_UNAUTHORIZED:
            headers.setdefault("WWW-Authenticate", authentication_challenge)
        return JSONResponse(content=initial_detail, status_code=status_code, headers=headers or None)

    return exception_handler


def register_common_errors(app: FastAPI) -> None:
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

    @app.exception_handler(BookDetailUnavailable)
    async def detail_unavailable(request: Request, exc: BookDetailUnavailable):
        return JSONResponse(
            status_code=503,
            headers={"Retry-After": "1", "Cache-Control": "no-store"},
            content={"message": "Book details temporarily unavailable", "error_code": "book_detail_unavailable"},
        )

    @app.exception_handler(UpstreamUnavailable)
    async def upstream_unavailable(request: Request, exc: UpstreamUnavailable):
        return JSONResponse(
            status_code=503,
            headers={"Retry-After": "1", "Cache-Control": "no-store"},
            content={"message": exc.message, "error_code": exc.error_code},
        )

    app.add_exception_handler(
        AuthenticationUnavailable,
        create_exception_handler(
            status.HTTP_503_SERVICE_UNAVAILABLE,
            {"message": "Authentication temporarily unavailable", "error_code": "authentication_unavailable"},
            extra_headers={"Cache-Control": "no-store"},
        ),
    )
    app.add_exception_handler(
        AccountDisabled,
        create_exception_handler(
            status.HTTP_403_FORBIDDEN,
            {"message": "Account has been disabled", "error_code": "account_disabled"},
            extra_headers={"Cache-Control": "no-store"},
        ),
    )
    app.add_exception_handler(
        AccountNotVerified,
        create_exception_handler(
            status.HTTP_403_FORBIDDEN,
            {
                "message": "Account Not verified",
                "error_code": "account_not_verified",
                "resolution": "Please check your email for verification details",
            },
        ),
    )
    app.add_exception_handler(
        PasswordMismatch,
        create_exception_handler(
            status.HTTP_400_BAD_REQUEST,
            {"message": "Passwords do not match", "error_code": "password_mismatch", "detail": "Passwords do not match"},
        ),
    )
    app.add_exception_handler(
        UserAlreadyExists,
        create_exception_handler(
            status.HTTP_409_CONFLICT,
            {"message": "Email or username already exists", "error_code": "user_exists"},
        ),
    )
    app.add_exception_handler(
        InvalidEmailToken,
        create_exception_handler(
            status.HTTP_400_BAD_REQUEST,
            {"message": "Invalid or expired email link", "error_code": "invalid_email_token"},
        ),
    )
    app.add_exception_handler(
        VerificationUnavailable,
        create_exception_handler(
            status.HTTP_503_SERVICE_UNAVAILABLE,
            {"message": "Email queue unavailable. Retry the email request.", "error_code": "verification_unavailable"},
        ),
    )
    app.add_exception_handler(
        UserNotFound,
        create_exception_handler(
            status.HTTP_404_NOT_FOUND,
            {"message": "User not found", "error_code": "user_not_found"},
        ),
    )
    app.add_exception_handler(
        BookNotFound,
        create_exception_handler(
            status.HTTP_404_NOT_FOUND,
            {"message": "Book Not Found", "error_code": "book_not_found"},
        ),
    )
    app.add_exception_handler(
        BookAlreadyExists,
        create_exception_handler(
            status.HTTP_409_CONFLICT,
            {"message": "Book with this ISBN already exists", "error_code": "book_exists"},
        ),
    )
    app.add_exception_handler(
        BookHasListings,
        create_exception_handler(
            status.HTTP_409_CONFLICT,
            {"message": "Book is referenced by a listing", "error_code": "book_has_listings"},
        ),
    )
    app.add_exception_handler(
        BookDeleting,
        create_exception_handler(
            status.HTTP_409_CONFLICT,
            {"message": "Book is currently being deleted", "error_code": "book_deleting"},
        ),
    )
    app.add_exception_handler(
        CatalogBarrierUnavailable,
        create_exception_handler(
            status.HTTP_503_SERVICE_UNAVAILABLE,
            {"message": "Book deletion check temporarily unavailable", "error_code": "catalog_barrier_unavailable"},
            extra_headers={"Retry-After": "1", "Cache-Control": "no-store"},
        ),
    )
    app.add_exception_handler(
        InvalidCredentials,
        create_exception_handler(
            status.HTTP_401_UNAUTHORIZED,
            {"message": "Invalid Email Or Password", "error_code": "invalid_email_or_password"},
        ),
    )
    app.add_exception_handler(
        InvalidToken,
        create_exception_handler(
            status.HTTP_401_UNAUTHORIZED,
            {
                "message": "Token is invalid Or expired",
                "resolution": "Please get new token",
                "error_code": "invalid_token",
            },
        ),
    )
    app.add_exception_handler(
        RevokedToken,
        create_exception_handler(
            status.HTTP_401_UNAUTHORIZED,
            {
                "message": "Token is invalid or has been revoked",
                "resolution": "Please get new token",
                "error_code": "token_revoked",
            },
        ),
    )
    app.add_exception_handler(
        AccessTokenRequired,
        create_exception_handler(
            status.HTTP_401_UNAUTHORIZED,
            {
                "message": "Please provide a valid access token",
                "resolution": "Please get an access token",
                "error_code": "access_token_required",
            },
        ),
    )
    app.add_exception_handler(
        RefreshTokenRequired,
        create_exception_handler(
            status.HTTP_401_UNAUTHORIZED,
            {
                "message": "Please provide a valid refresh token",
                "resolution": "Please get an refresh token",
                "error_code": "refresh_token_required",
            },
        ),
    )
    app.add_exception_handler(
        InsufficientPermission,
        create_exception_handler(
            status.HTTP_403_FORBIDDEN,
            {
                "message": "You do not have enough permissions to perform this action",
                "error_code": "insufficient_permissions",
            },
        ),
    )
    app.add_exception_handler(
        ListingNotFound,
        create_exception_handler(
            status.HTTP_404_NOT_FOUND,
            {"message": "Listing not found", "error_code": "listing_not_found"},
        ),
    )
    app.add_exception_handler(
        ListingAlreadyActive,
        create_exception_handler(
            status.HTTP_409_CONFLICT,
            {"message": "Seller already has an active listing for this book", "error_code": "listing_already_active"},
        ),
    )
    app.add_exception_handler(
        ListingInactive,
        create_exception_handler(
            status.HTTP_409_CONFLICT,
            {"message": "Listing is inactive", "error_code": "listing_inactive"},
        ),
    )
    app.add_exception_handler(
        InsufficientStock,
        create_exception_handler(
            status.HTTP_409_CONFLICT,
            {"message": "Not enough available stock", "error_code": "insufficient_stock"},
        ),
    )
    app.add_exception_handler(
        StockLimitExceeded,
        create_exception_handler(
            status.HTTP_409_CONFLICT,
            {"message": "Stock limit exceeded", "error_code": "stock_limit_exceeded"},
        ),
    )
    app.add_exception_handler(
        IdempotencyConflict,
        create_exception_handler(
            status.HTTP_409_CONFLICT,
            {"message": "Idempotency key was used for a different order", "error_code": "idempotency_conflict"},
        ),
    )
    app.add_exception_handler(
        SelfPurchase,
        create_exception_handler(
            status.HTTP_403_FORBIDDEN,
            {"message": "Sellers cannot order their own listing", "error_code": "self_purchase"},
        ),
    )
    app.add_exception_handler(
        OrderNotFound,
        create_exception_handler(
            status.HTTP_404_NOT_FOUND,
            {"message": "Order not found", "error_code": "order_not_found"},
        ),
    )
    app.add_exception_handler(
        OrderStateConflict,
        create_exception_handler(
            status.HTTP_409_CONFLICT,
            {"message": "Order cannot be cancelled from its current status", "error_code": "order_state_conflict"},
        ),
    )
    app.add_exception_handler(
        InvalidPaymentSignature,
        create_exception_handler(
            status.HTTP_401_UNAUTHORIZED,
            {"message": "Invalid simulated payment signature", "error_code": "invalid_payment_signature"},
            authentication_challenge='HMAC realm="simulated-payment"',
        ),
    )
    app.add_exception_handler(
        SimulatedPaymentUnavailable,
        create_exception_handler(
            status.HTTP_503_SERVICE_UNAVAILABLE,
            {"message": "Simulated payment is unavailable", "error_code": "simulated_payment_unavailable"},
        ),
    )
    app.add_exception_handler(
        OrderExpired,
        create_exception_handler(
            status.HTTP_409_CONFLICT,
            {"message": "Order has expired", "error_code": "order_expired"},
        ),
    )
    app.add_exception_handler(
        PaymentAmountMismatch,
        create_exception_handler(
            status.HTTP_409_CONFLICT,
            {"message": "Payment amount does not match order", "error_code": "payment_amount_mismatch"},
        ),
    )
    app.add_exception_handler(
        PaymentTxnConflict,
        create_exception_handler(
            status.HTTP_409_CONFLICT,
            {"message": "Transaction ID was used for a different payment", "error_code": "payment_txn_conflict"},
        ),
    )
    app.add_exception_handler(
        ReviewNotFound,
        create_exception_handler(
            status.HTTP_404_NOT_FOUND,
            {"message": "Review not found", "error_code": "review_not_found"},
        ),
    )
    app.add_exception_handler(
        TagNotFound,
        create_exception_handler(
            status.HTTP_404_NOT_FOUND,
            {"message": "Tag Not Found", "error_code": "tag_not_found"},
        ),
    )
    app.add_exception_handler(
        TagAlreadyExists,
        create_exception_handler(
            status.HTTP_409_CONFLICT,
            {"message": "Tag Already exists", "error_code": "tag_exists"},
        ),
    )

    @app.exception_handler(PoolTimeout)
    async def database_busy(request: Request, exc: PoolTimeout):
        return JSONResponse(
            status_code=503,
            headers={"Retry-After": "1", "Cache-Control": "no-store"},
            content={"message": "Database temporarily busy", "error_code": "database_busy"},
        )

    @app.exception_handler(SQLAlchemyError)
    async def database_error(request: Request, exc: SQLAlchemyError):
        return JSONResponse(
            content={"message": "Oops! Something went wrong", "error_code": "server_error"},
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )

    @app.exception_handler(500)
    async def internal_server_error(request: Request, exc: Exception):
        return JSONResponse(
            content={"message": "Oops! Something went wrong", "error_code": "server_error"},
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )
