from uuid import UUID

from src.books.schemas import BookBrowseQuery, BookCreateModel, BookUpdateModel

BOOKS = "/api/v1/books"


def test_get_all_books(test_client, fake_book_service, fake_session, test_book):
    expected = {"items": [test_book], "page": 1, "page_size": 20, "has_next": False}
    fake_book_service.get_page.return_value = expected
    response = test_client.get(f"{BOOKS}/")
    assert response.status_code == 200 and response.json() == expected
    fake_book_service.get_page.assert_awaited_once_with(BookBrowseQuery(), fake_session)


def test_create_book(test_client, fake_book_service, fake_session, actor, test_book):
    data = {k: v for k, v in test_book.items() if k in BookCreateModel.model_fields}
    fake_book_service.create_book.return_value = test_book
    response = test_client.post(f"{BOOKS}/", json=data)
    assert response.status_code == 201 and response.json() == test_book
    fake_book_service.create_book.assert_awaited_once_with(BookCreateModel(**data), actor.uid, fake_session)


def test_get_book_by_uid(test_client, fake_book_service, fake_session, test_book):
    expected = {**test_book, "reviews": [], "tags": []}
    fake_book_service.get_book.return_value = expected
    response = test_client.get(f"{BOOKS}/{test_book['uid']}")
    assert response.status_code == 200 and response.json() == expected
    fake_book_service.get_book.assert_awaited_once_with(UUID(test_book["uid"]), fake_session)


def test_update_book_by_uid(test_client, fake_book_service, fake_session, actor, test_book):
    patch = {"title": "New title"}
    expected = {**test_book, **patch}
    fake_book_service.update_book.return_value = expected
    response = test_client.patch(f"{BOOKS}/{test_book['uid']}", json=patch)
    assert response.status_code == 200 and response.json() == expected
    fake_book_service.update_book.assert_awaited_once_with(
        UUID(test_book["uid"]), BookUpdateModel(**patch), fake_session, actor=actor
    )
