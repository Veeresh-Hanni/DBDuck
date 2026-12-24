from __future__ import annotations

from datetime import datetime

from sqlalchemy.dialects import mysql
from sqlalchemy.schema import CreateTable

from DBDuck import UDOM
from DBDuck.alembic_support import build_metadata_from_models
from DBDuck.models import (
    Boolean,
    Column,
    DateTime,
    DateTimeField,
    ForeignKey,
    Integer,
    ManyToMany,
    ManyToOne,
    OneToMany,
    OneToOne,
    String,
    UModel,
)


class Order(UModel):
    class Meta:
        db_table = "orders"

    order_id = Column(Integer, primary_key=True)
    customer = Column(String, nullable=False)
    paid = Column(Boolean, default=False)


class Customer(UModel):
    class Meta:
        db_table = "customers"

    id = Column(Integer, primary_key=True)
    name = Column(String, nullable=False)


class Invoice(UModel):
    class Meta:
        db_table = "invoices"

    id = Column(Integer, primary_key=True)
    customer_id = ForeignKey(Customer)
    amount = Column(Integer, nullable=False)
    customer = ManyToOne(Customer, fk_field="customer_id")


class Profile(UModel):
    class Meta:
        db_table = "profiles"

    id = Column(Integer, primary_key=True)
    customer_id = ForeignKey(Customer)
    bio = Column(String, nullable=False)


class Tag(UModel):
    class Meta:
        db_table = "tags"

    id = Column(Integer, primary_key=True)
    name = Column(String, nullable=False)


class InvoiceTag(UModel):
    class Meta:
        db_table = "invoice_tags"

    id = Column(Integer, primary_key=True)
    invoice_id = Column(Integer, nullable=False)
    tag_id = Column(Integer, nullable=False)


Customer.profile = OneToOne(Profile, foreign_key="customer_id", local_key="id")
Customer.invoices = OneToMany(Invoice, foreign_key="customer_id", local_key="id")
Invoice.tags = ManyToMany(Tag, through=InvoiceTag, from_key="invoice_id", to_key="tag_id")


def test_datetime_fields_normalize_and_round_trip_as_native_datetimes(tmp_path) -> None:
    class AuditEvent(UModel):
        class Meta:
            db_table = "audit_events_datetime"

        id = Column(Integer, primary_key=True)
        happened_at = Column(DateTime, nullable=False)
        created_at = Column(DateTimeField(auto_now_add=True), nullable=False)
        updated_at = Column(DateTimeField(auto_now=True), nullable=False)

    db_file = tmp_path / "dbduck_datetime_fields.db"
    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{db_file.as_posix()}")
    AuditEvent.bind(db)

    event = AuditEvent(id=1, happened_at="2026-11-04T09:30:00")
    assert isinstance(event.created_at, datetime)
    event.save()
    first_updated_at = event.updated_at

    fetched = AuditEvent.find_one(where={"id": 1})
    assert fetched is not None
    assert fetched.happened_at == datetime(2026, 11, 4, 9, 30)
    assert isinstance(fetched.created_at, datetime)
    assert isinstance(fetched.updated_at, datetime)

    fetched.update(data={}, where={"id": 1})
    refreshed = AuditEvent.find_one(where={"id": 1})
    assert refreshed is not None
    assert refreshed.updated_at >= first_updated_at


def test_integer_auto_field_generates_and_assigns_primary_keys(tmp_path) -> None:
    class AutoRecord(UModel):
        class Meta:
            db_table = "auto_records"

        id = Column(Integer, auto=True)
        name = Column(String, nullable=False)

    db_file = tmp_path / "dbduck_auto_fields.db"
    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{db_file.as_posix()}")
    AutoRecord.bind(db)

    first = AutoRecord(name="first")
    second = AutoRecord(name="second")
    first.save()
    second.save()

    assert (first.id, second.id) == (1, 2)
    assert [record.name for record in AutoRecord.find(order_by="id")] == ["first", "second"]


def test_custom_named_auto_field_creates_the_declared_column(tmp_path) -> None:
    class AutoRecord(UModel):
        class Meta:
            db_table = "custom_auto_records"

        record_id = Column(Integer, auto=True)
        name = Column(String, nullable=False)

    db_file = tmp_path / "dbduck_custom_auto_fields.db"
    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{db_file.as_posix()}")
    AutoRecord.bind(db)

    first = AutoRecord(name="first")
    first.save()

    assert first.record_id == 1
    assert AutoRecord.find_one(where={"record_id": 1}).name == "first"


def test_dbduck_models_django_style_sqlite_crud(tmp_path) -> None:
    db_file = tmp_path / "dbduck_models_compat.db"
    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{db_file.as_posix()}")
    Order.bind(db)

    created = Order(order_id=1, customer="Alice").save()
    assert created["rows_affected"] == 1

    rows = Order.find(where={"customer": "Alice"}, limit=1)
    assert len(rows) == 1
    assert rows[0].paid is False

    updated = rows[0].update(data={"paid": True}, where={"order_id": 1})
    assert updated["rows_affected"] == 1

    fetched = Order.find_one(where={"order_id": 1})
    assert fetched is not None
    assert fetched.customer == "Alice"
    assert fetched.paid is True

    deleted = fetched.delete(where={"order_id": 1})
    assert deleted["rows_affected"] == 1


def test_dbduck_models_query_accepts_column_attributes(tmp_path) -> None:
    db_file = tmp_path / "dbduck_models_attr_query.db"
    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{db_file.as_posix()}")
    Order.bind(db)
    Order.bulk_create(
        [
            Order(order_id=1, customer="Alice", paid=True),
            Order(order_id=2, customer="Bob", paid=True),
            Order(order_id=3, customer="Cara", paid=False),
        ]
    )

    rows = (
        Order.query()
        .where({Order.paid: True})
        .where_in(Order.order_id, [1, 2])
        .select(Order.customer, Order.order_id)
        .order_by(-Order.order_id)
        .find()
    )

    assert [row.customer for row in rows] == ["Bob", "Alice"]


def test_dbduck_models_foreign_key_accepts_model_instance(tmp_path) -> None:
    db_file = tmp_path / "dbduck_models_fk.db"
    db = UDOM(db_type="sql", db_instance="mysql", url=f"sqlite:///{db_file.as_posix()}")
    Customer.bind(db)
    Invoice.bind(db)

    Customer(id=1, name="Alice").save()
    alice = Customer.find_one(where={"id": 1})
    assert alice is not None

    created = Invoice(id=10, customer_id=alice, amount=500).save()
    assert created["rows_affected"] == 1

    rows = Invoice.find(where={"customer_id": 1}, limit=1)
    assert len(rows) == 1
    assert rows[0].amount == 500
    assert rows[0].customer is not None
    assert rows[0].customer.name == "Alice"


def test_dbduck_models_relate_fetches_foreign_key_and_single_relations(tmp_path) -> None:
    db_file = tmp_path / "dbduck_models_relate.db"
    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{db_file.as_posix()}")
    Customer.bind(db)
    Invoice.bind(db)
    Profile.bind(db)

    Customer(id=1, name="Alice").save()
    Invoice(id=20, customer_id=1, amount=800).save()
    Profile(id=30, customer_id=1, bio="VIP").save()

    invoice = Invoice.find_one(where={"id": 20})
    assert invoice is not None
    customer_from_fk = invoice.related("customer_id")
    customer_from_relation = invoice.related("customer")

    assert customer_from_fk is not None
    assert customer_from_fk.name == "Alice"
    assert customer_from_relation is not None
    assert customer_from_relation.name == "Alice"

    alice = Customer.find_one(where={"id": 1})
    assert alice is not None
    profile = alice.related("profile")
    assert profile is not None
    assert profile.bio == "VIP"


def test_dbduck_models_many_relate_fetches_to_many_relations(tmp_path) -> None:
    db_file = tmp_path / "dbduck_models_many_relate.db"
    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{db_file.as_posix()}")
    Customer.bind(db)
    Invoice.bind(db)
    Tag.bind(db)
    InvoiceTag.bind(db)

    Customer(id=1, name="Alice").save()
    Invoice(id=100, customer_id=1, amount=250).save()
    Invoice(id=101, customer_id=1, amount=350).save()
    Tag(id=1, name="urgent").save()
    Tag(id=2, name="paid").save()
    InvoiceTag(id=1001, invoice_id=100, tag_id=1).save()
    InvoiceTag(id=1002, invoice_id=100, tag_id=2).save()

    alice = Customer.find_one(where={"id": 1})
    assert alice is not None
    invoices = alice.many_related("invoices")
    assert sorted(invoice.amount for invoice in invoices) == [250, 350]

    invoice = Invoice.find_one(where={"id": 100})
    assert invoice is not None
    tags = invoice.many_related("tags")
    assert sorted(tag.name for tag in tags) == ["paid", "urgent"]


def test_udom_related_and_many_related_delegate_to_model_relations(tmp_path) -> None:
    db_file = tmp_path / "dbduck_udom_relations.db"
    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{db_file.as_posix()}")
    Customer.bind(db)
    Invoice.bind(db)

    Customer(id=1, name="Alice").save()
    Invoice(id=150, customer_id=1, amount=500).save()
    Invoice(id=151, customer_id=1, amount=700).save()

    invoice = Invoice.find_one(where={"id": 150})
    customer = Customer.find_one(where={"id": 1})
    assert invoice is not None
    assert customer is not None

    owner = db.related(invoice, "customer")
    invoices = db.many_related(customer, "invoices")

    assert owner is not None
    assert owner.name == "Alice"
    assert sorted(item.amount for item in invoices) == [500, 700]


def test_dbduck_models_many_related_many_to_many_uses_single_batched_query(tmp_path) -> None:
    import re

    from sqlalchemy import event

    db_file = tmp_path / "dbduck_models_m2m_batched.db"
    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{db_file.as_posix()}")
    Customer.bind(db)
    Invoice.bind(db)
    Tag.bind(db)
    InvoiceTag.bind(db)

    Customer(id=1, name="Asha").save()
    Invoice(id=200, customer_id=1, amount=999).save()
    for tag_id, name in ((10, "a"), (11, "b"), (12, "c")):
        Tag(id=tag_id, name=name).save()
    for link_id, tag_id in ((2001, 10), (2002, 11), (2003, 12)):
        InvoiceTag(id=link_id, invoice_id=200, tag_id=tag_id).save()

    invoice = Invoice.find_one(where={"id": 200})
    assert invoice is not None

    engine = db.adapter.engine
    tag_selects: list[str] = []

    def _record(conn, cursor, statement, parameters, context, executemany):
        if re.search(r'from\s+["`\[]?tags\b', statement, re.IGNORECASE):
            tag_selects.append(statement)

    event.listen(engine, "before_cursor_execute", _record)
    try:
        tags = invoice.many_related("tags")
    finally:
        event.remove(engine, "before_cursor_execute", _record)

    assert sorted(tag.name for tag in tags) == ["a", "b", "c"]
    # Three tags resolved through one batched IN query instead of one per id (N+1 -> 1).
    assert len(tag_selects) == 1


def test_dbduck_models_query_related_loads_single_relations(tmp_path) -> None:
    import re

    from sqlalchemy import event

    db_file = tmp_path / "dbduck_models_query_related.db"
    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{db_file.as_posix()}")
    Customer.bind(db)
    Invoice.bind(db)

    Customer(id=1, name="Alice").save()
    Customer(id=2, name="Bob").save()
    Invoice(id=300, customer_id=1, amount=125).save()
    Invoice(id=301, customer_id=2, amount=225).save()

    statements: list[str] = []

    def _record(conn, cursor, statement, parameters, context, executemany):
        if statement.lstrip().upper().startswith("SELECT"):
            statements.append(statement)

    event.listen(db.adapter.engine, "before_cursor_execute", _record)
    try:
        invoices = Invoice.query().related("customer").find()
        assert [invoice.customer.name for invoice in invoices] == ["Alice", "Bob"]
    finally:
        event.remove(db.adapter.engine, "before_cursor_execute", _record)

    assert len(invoices) == 2
    assert len(statements) == 1
    assert re.search(r"left\s+(?:outer\s+)?join\s+.*customers", statements[0], re.IGNORECASE)


def test_dbduck_models_query_many_related_loads_collections(tmp_path) -> None:
    import re

    from sqlalchemy import event

    db_file = tmp_path / "dbduck_models_query_many_related.db"
    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{db_file.as_posix()}")
    Customer.bind(db)
    Invoice.bind(db)
    Tag.bind(db)
    InvoiceTag.bind(db)

    Customer(id=1, name="Alice").save()
    Customer(id=2, name="Bob").save()
    Invoice(id=400, customer_id=1, amount=250).save()
    Invoice(id=401, customer_id=1, amount=350).save()
    Invoice(id=402, customer_id=2, amount=450).save()
    Tag(id=20, name="urgent").save()
    Tag(id=21, name="paid").save()
    InvoiceTag(id=4001, invoice_id=400, tag_id=20).save()
    InvoiceTag(id=4002, invoice_id=400, tag_id=21).save()
    InvoiceTag(id=4003, invoice_id=401, tag_id=21).save()

    statements: list[str] = []

    def _record(conn, cursor, statement, parameters, context, executemany):
        if statement.lstrip().upper().startswith("SELECT"):
            statements.append(statement)

    event.listen(db.adapter.engine, "before_cursor_execute", _record)
    try:
        customers = Customer.query().many_related("invoices").find()
        invoices = Invoice.query().many_related("tags").find()
        projected = Customer.query().select("name").many_related("invoices").find()
        assert sorted(item.amount for item in customers[0].invoices) == [250, 350]
        assert [item.amount for item in customers[1].invoices] == [450]
        assert sorted(item.amount for item in projected[0].invoices) == [250, 350]
        assert projected[0].to_dict() == {"name": "Alice"}
        assert sorted(tag.name for tag in invoices[0].tags) == ["paid", "urgent"]
        assert [tag.name for tag in invoices[1].tags] == ["paid"]
        assert invoices[2].tags == []
    finally:
        event.remove(db.adapter.engine, "before_cursor_execute", _record)

    customer_selects = [statement for statement in statements if re.search(r"from\s+[\[\"`]?customers\b", statement, re.IGNORECASE)]
    invoice_selects = [statement for statement in statements if re.search(r"from\s+[\[\"`]?invoices\b", statement, re.IGNORECASE)]
    through_selects = [statement for statement in statements if re.search(r"from\s+[\[\"`]?invoice_tags\b", statement, re.IGNORECASE)]
    tag_selects = [statement for statement in statements if re.search(r"from\s+[\[\"`]?tags\b", statement, re.IGNORECASE)]
    assert len(customer_selects) == 2
    assert len(invoice_selects) == 3
    assert len(through_selects) == 1
    assert len(tag_selects) == 1


def test_direct_relation_helpers_populate_descriptor_cache(tmp_path) -> None:
    import re

    from sqlalchemy import event

    db_file = tmp_path / "dbduck_direct_relation_cache.db"
    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{db_file.as_posix()}")
    Customer.bind(db)
    Invoice.bind(db)
    Customer(id=1, name="Alice").save()
    Invoice(id=600, customer_id=1, amount=50).save()
    invoice = Invoice.find_one(where={"id": 600})
    assert invoice is not None

    customer_selects: list[str] = []

    def _record(conn, cursor, statement, parameters, context, executemany):
        if re.search(r"from\s+[\[\"`]?customers\b", statement, re.IGNORECASE):
            customer_selects.append(statement)

    event.listen(db.adapter.engine, "before_cursor_execute", _record)
    try:
        assert invoice.related("customer").name == "Alice"
        assert invoice.customer.name == "Alice"
    finally:
        event.remove(db.adapter.engine, "before_cursor_execute", _record)

    assert len(customer_selects) == 1


def test_dbduck_models_relations_one_to_one_one_to_many_many_to_many(tmp_path) -> None:
    db_file = tmp_path / "dbduck_models_relations.db"
    db = UDOM(db_type="sql", db_instance="mysql", url=f"sqlite:///{db_file.as_posix()}")
    Customer.bind(db)
    Profile.bind(db)
    Invoice.bind(db)
    Tag.bind(db)
    InvoiceTag.bind(db)

    Customer(id=1, name="Alice").save()
    Profile(id=11, customer_id=1, bio="First customer").save()
    Invoice(id=100, customer_id=1, amount=250).save()
    Invoice(id=101, customer_id=1, amount=350).save()
    Tag(id=1, name="urgent").save()
    Tag(id=2, name="paid").save()
    InvoiceTag(id=1001, invoice_id=100, tag_id=1).save()
    InvoiceTag(id=1002, invoice_id=100, tag_id=2).save()

    alice = Customer.find_one(where={"id": 1})
    assert alice is not None
    assert alice.profile is not None
    assert alice.profile.bio == "First customer"

    invoices = alice.invoices
    assert len(invoices) == 2
    amounts = sorted(i.amount for i in invoices)
    assert amounts == [250, 350]

    inv = Invoice.find_one(where={"id": 100})
    assert inv is not None
    tags = inv.tags
    assert len(tags) == 2
    assert sorted(t.name for t in tags) == ["paid", "urgent"]


def test_dbduck_models_create_table_and_migration_history(tmp_path) -> None:
    db_file = tmp_path / "dbduck_models_migrations.db"
    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{db_file.as_posix()}")

    class UserV1(UModel):
        class Meta:
            db_table = "users"

        id = Column(Integer, primary_key=True)
        name = Column(String, nullable=False)
        role = Column(String, default="user")
        active = Column(Boolean, default=False)

    UserV1.bind(db)
    created = UserV1.create_table()
    assert created["table"] == "users"

    UserV1(id=1, name="Asha", role="admin", active=True).save()
    history = UserV1.migration_history()
    assert len(history) == 1
    assert history[0]["operation"] == "create_table"


def test_dbduck_models_migrate_adds_missing_columns_without_recreating_db(tmp_path) -> None:
    db_file = tmp_path / "dbduck_models_add_column.db"
    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{db_file.as_posix()}")

    class UserV1(UModel):
        class Meta:
            db_table = "users"

        id = Column(Integer, primary_key=True)
        name = Column(String, nullable=False)
        active = Column(Boolean, default=False)

    class UserV2(UModel):
        class Meta:
            db_table = "users"

        id = Column(Integer, primary_key=True)
        name = Column(String, nullable=False)
        active = Column(Boolean, default=False)
        age = Column(Integer, nullable=True)

    UserV1.bind(db)
    UserV1.create_table()
    UserV1(id=1, name="Asha", active=True).save()

    UserV2.bind(db)
    migrated = UserV2.migrate()
    assert migrated["created"] is False
    assert "age" in migrated["added_columns"]

    UserV2(id=2, name="Mira", active=False, age=29).save()
    fetched = UserV2.find_one(where={"id": 2})
    assert fetched is not None
    assert fetched.age == 29

    history = UserV2.migration_history()
    operations = [row["operation"] for row in history]
    assert "create_table" in operations
    assert "add_column" in operations


def test_udom_migrate_models_runs_multiple_model_migrations(tmp_path) -> None:
    db_file = tmp_path / "dbduck_migrate_models.db"
    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{db_file.as_posix()}")

    class User(UModel):
        class Meta:
            db_table = "users"

        id = Column(Integer, primary_key=True)
        name = Column(String, nullable=False)

    class Team(UModel):
        class Meta:
            db_table = "teams"

        id = Column(Integer, primary_key=True)
        title = Column(String, nullable=False)

    results = db.migrate_models(User, Team)
    tables = {item["table"] for item in results}
    assert tables == {"users", "teams"}


def test_udom_migrate_models_creates_related_tables_in_dependency_order(tmp_path) -> None:
    db_file = tmp_path / "dbduck_migrate_related_models.db"
    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{db_file.as_posix()}")

    class Customer(UModel):
        class Meta:
            db_table = "customers_related"

        id = Column(Integer, primary_key=True)
        name = Column(String, nullable=False)

    class Profile(UModel):
        class Meta:
            db_table = "profiles_related"

        id = Column(Integer, primary_key=True)
        customer_id = ForeignKey(Customer)
        bio = Column(String, nullable=False)

    class Order(UModel):
        class Meta:
            db_table = "orders_related"

        id = Column(Integer, primary_key=True)
        customer_id = ForeignKey(Customer)
        status = Column(String, nullable=False, default="pending")

    results = db.migrate_models(Customer, Profile, Order)

    assert [item["table"] for item in results] == ["customers_related", "profiles_related", "orders_related"]
    assert all(item["created"] is True for item in results)

    Customer(id=1, name="Asha").save()
    Profile(id=1, customer_id=1, bio="VIP").save()
    Order(id=1, customer_id=1, status="pending").save()

    assert Customer.find_one(where={"id": 1}) is not None
    assert Profile.find_one(where={"id": 1}) is not None
    assert Order.find_one(where={"id": 1}) is not None


def test_dbduck_models_migrate_adds_non_nullable_column_when_default_exists(tmp_path) -> None:
    db_file = tmp_path / "dbduck_models_add_defaulted_column.db"
    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{db_file.as_posix()}")

    class UserV1(UModel):
        class Meta:
            db_table = "users_defaulted"

        id = Column(Integer, primary_key=True)
        name = Column(String, nullable=False)

    class UserV2(UModel):
        class Meta:
            db_table = "users_defaulted"

        id = Column(Integer, primary_key=True)
        name = Column(String, nullable=False)
        role = Column(String, nullable=False, default="user")

    UserV1.bind(db)
    UserV1.create_table()
    UserV1(id=1, name="Asha").save()

    UserV2.bind(db)
    migrated = UserV2.migrate()
    assert migrated["created"] is False
    assert "role" in migrated["added_columns"]

    fetched_existing = UserV2.find_one(where={"id": 1})
    assert fetched_existing is not None
    assert fetched_existing.role == "user"

    UserV2(id=2, name="Mira").save()
    fetched_new = UserV2.find_one(where={"id": 2})
    assert fetched_new is not None
    assert fetched_new.role == "user"


def test_alembic_metadata_uses_mysql_safe_varchar_lengths() -> None:
    class Customer(UModel):
        class Meta:
            db_table = "customers_mysql_safe"

        id = Column(Integer, primary_key=True)
        name = Column(String, nullable=False)

    metadata = build_metadata_from_models([Customer])
    ddl = str(CreateTable(metadata.tables["customers_mysql_safe"]).compile(dialect=mysql.dialect()))
    assert "VARCHAR(255)" in ddl


def test_dbduck_models_manager_get_or_create_and_update_or_create(tmp_path) -> None:
    db_file = tmp_path / "dbduck_models_manager.db"
    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{db_file.as_posix()}")

    class User(UModel):
        class Meta:
            db_table = "users_manager"

        id = Column(Integer, primary_key=True)
        name = Column(String, nullable=False)
        role = Column(String, nullable=False, default="user")

    User.bind(db)
    User.migrate()

    created, was_created = User.objects.get_or_create(id=1, defaults={"name": "Asha"})
    assert was_created is True
    assert created.name == "Asha"
    assert created.role == "user"

    same, was_created = User.objects.get_or_create(id=1, defaults={"name": "Ignored"})
    assert was_created is False
    assert same.id == 1

    updated, was_created = User.objects.update_or_create(id=1, defaults={"name": "Mira", "role": "admin"})
    assert was_created is False
    assert updated.name == "Mira"
    assert updated.role == "admin"

    fetched = User.objects.get(id=1)
    assert fetched.name == "Mira"
    assert fetched.role == "admin"


def test_dbduck_models_save_updates_existing_row_by_primary_key(tmp_path) -> None:
    db_file = tmp_path / "dbduck_models_save_update.db"
    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{db_file.as_posix()}")

    class User(UModel):
        class Meta:
            db_table = "users_save_update"

        id = Column(Integer, primary_key=True)
        name = Column(String, nullable=False)
        role = Column(String, nullable=False, default="user")

    User.bind(db)
    User.migrate()

    user = User(id=1, name="Asha")
    user.save()
    user.name = "Asha Updated"
    user.role = "admin"
    result = user.save()

    assert result["rows_affected"] == 1
    assert User.objects.count() == 1

    fetched = User.objects.get(id=1)
    assert fetched.name == "Asha Updated"
    assert fetched.role == "admin"

    fetched.name = "Asha Final"
    fetched.refresh_from_db()
    assert fetched.name == "Asha Updated"
