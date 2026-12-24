# DBDuck — One API for every database

[![PyPI version](https://img.shields.io/pypi/v/dbduck.svg)](https://pypi.org/project/dbduck/)
[![Python versions](https://img.shields.io/pypi/pyversions/dbduck.svg)](https://pypi.org/project/dbduck/)
[![CI](https://img.shields.io/github/actions/workflow/status/Veeresh-Hanni/DBDuck/ci.yml?branch=main)](https://github.com/Veeresh-Hanni/DBDuck/actions)
[![License](https://img.shields.io/github/license/Veeresh-Hanni/DBDuck)](LICENSE)

Current release: **0.5.0**

<p align="center">
  <img src="docs/assets/dbduck-logo.png" alt="DBDuck Logo" bg="black" />
</p>

DBDuck is a Universal Data Object Model (UDOM): one Python API for SQL, MongoDB, Neo4j, Qdrant, and async data workflows.

## The problem
You use Postgres and MongoDB and Qdrant and Neo4j.
That means four clients, four query styles, four error formats, and four security surfaces.
Every feature team ends up rebuilding the same validation, retries, logging, and model plumbing.
The more backends you add, the more your application code turns into adapter glue.

## The solution
```python
# BEFORE: four clients, four mental models
import asyncpg
from pymongo import MongoClient
from neo4j import GraphDatabase
from qdrant_client import QdrantClient

# 40+ lines of setup, auth, query translation, and result normalization
```

```python
# AFTER: one API, one model, one error surface
from DBDuck import UDOM

sql = UDOM(url="postgresql+psycopg2://...")
mongo = UDOM(db_type="nosql", db_instance="mongodb", url="mongodb://localhost:27017/app")
graph = UDOM(db_type="graph", db_instance="neo4j", url="bolt://localhost:7687")
vector = UDOM(db_type="vector", db_instance="qdrant", url="http://localhost:6333")

orders = sql.find("orders", where={"paid": True})
profiles = mongo.find("profiles", where={"active": True})
related = graph.find_related("User", id="u1", rel_type="PURCHASED")
nearest = vector.search_similar("products", vector=[0.1, 0.2, 0.3], top_k=5)
```

## Install
```bash
pip install dbduck
pip install dbduck[mysql]    # MySQL + PyMySQL
pip install dbduck[postgres] # PostgreSQL + psycopg2
pip install dbduck[mssql]    # SQL Server + pyodbc
pip install dbduck[sql]      # All sync SQL drivers
pip install dbduck[mongo]    # MongoDB support
pip install dbduck[async]    # AsyncUDOM
pip install dbduck[vector]   # Vector DB (Qdrant)
pip install dbduck[graph]    # Neo4j
pip install dbduck[all]      # Everything
```

## Quick start

### Native database shells

Use `dbduck dbshell` to open the native shell selected from `DATABASE_URL`.
The command works from PowerShell, Command Prompt, macOS, and Linux:

```bash
DATABASE_URL=postgresql+psycopg2://user:password@localhost:5432/app dbduck dbshell
DATABASE_URL=mysql+pymysql://root:password@localhost:3306/app dbduck dbshell
DATABASE_URL=mongodb://localhost:27017/app dbduck dbshell
DATABASE_URL=sqlite:///app.db dbduck dbshell

# PowerShell
$env:DATABASE_URL = "******localhost:5432/app"; dbduck dbshell

# Windows Command Prompt
set DATABASE_URL=******localhost:5432/app && dbduck dbshell
```

DBDuck launches `psql`, `mysql`, `mongosh`, or `sqlite3` without a shell wrapper.
On SQL Server it launches `sqlcmd`. Install the corresponding native client and
ensure it is on `PATH`; DBDuck does not bundle database client executables.
Pass native options after `--`, for example `dbduck dbshell -- --no-psqlrc`.

The interactive `dbduck shell` limits `FIND` results to 1,000 rows by default,
which prevents accidental large scans from blocking the terminal. Configure it
with `dbduck shell --max-rows 250` or `DBDUCK_CLI_MAX_ROWS`; use `0` only when
an unbounded result is intentional.

### SQLite
```python
from DBDuck import UDOM

db = UDOM(url="sqlite:///app.db")
db.create("users", {"id": 1, "name": "Asha", "active": True})
users = db.find("users", where={"active": True})
print(users)
```

### MongoDB
```python
from DBDuck import UDOM

db = UDOM(db_type="nosql", db_instance="mongodb", url="mongodb://localhost:27017/app")
db.create("profiles", {"id": "p1", "name": "Nila", "active": True})
profiles = db.find("profiles", where={"active": True})
print(profiles)
```

### Async Postgres
```python
import asyncio
from DBDuck.udom.async_udom import AsyncUDOM

async def main():
    db = AsyncUDOM(url="postgresql+psycopg2://username:pass@localhost:5432/app")
    await db.create("users", {"id": 1, "name": "Ishan", "active": True})
    print(await db.find("users", where={"active": True}))
    await db.close()

asyncio.run(main())
```

### Qdrant
```python
from DBDuck import UDOM

db = UDOM(db_type="vector", db_instance="qdrant", url="http://localhost:6333")
db.create_collection("products", vector_size=3, distance="cosine")
db.upsert_vector("products", id="p1", vector=[0.1, 0.2, 0.3], metadata={"name": "Widget"})
print(db.search_similar("products", vector=[0.1, 0.2, 0.3], top_k=3))
```

### Neo4j
```python
from DBDuck import UDOM

db = UDOM(db_type="graph", db_instance="neo4j", url="bolt://localhost:7687", auth=("neo4j", "password"))
db.create("User", {"id": "u1", "name": "Mira"})
db.create("Company", {"id": "c1", "name": "DBDuck"})
db.create_relationship("User", "u1", "WORKS_AT", "Company", "c1", {"role": "Engineer"})
print(db.find_related("User", id="u1", rel_type="WORKS_AT", target_label="Company"))
```

## Developer-friendly setup
- For SQL backends, DBDuck can infer the backend directly from the URL:
  - `UDOM(url="sqlite:///app.db")`
  - `UDOM(url="mysql+pymysql://username:pass@localhost:3306/app")`
  - `UDOM(url="postgresql+psycopg2://username:pass@localhost:5432/app")`
  - `UDOM(url="mssql+pyodbc:///?odbc_connect=...")`
- Explicit configuration still works if you prefer it:
  - `UDOM(db_type="sql", db_instance="postgres", url="...")`
- Common SQL aliases are accepted:
  - `postgres`, `postgresql`, `psql`, `pg`
  - `mssql`, `sqlserver`

## Supported backends

| Backend | Type | Status | Install extra |
| --- | --- | --- | --- |
| SQLite | SQL | Production-capable | base |
| MySQL | SQL | Production-capable | `mysql` or `sql` |
| PostgreSQL | SQL | Production-capable | `postgres` or `sql` |
| SQL Server | SQL | Production-capable | `mssql` |
| MongoDB | NoSQL | Production-capable | `mongo` |
| Neo4j | Graph | Production-capable | `graph` |
| Qdrant | Vector | Production-capable | `vector` |
| Pinecone | Vector | Stub/TODO | planned |
| Weaviate | Vector | Stub/TODO | planned |
| Chroma | Vector | Stub/TODO | planned |
| AI backends | AI | Experimental pass-through | planned |

## Core API reference
- `create(entity, data)`: insert one record, document, node, or vector payload.
- `create_many(entity, rows)`: batch insert records or documents.
- `find(entity, where=None, order_by=None, limit=None)`: fetch matching records.
- `find_page(entity, page=1, page_size=20, where=None, order_by=None)`: offset pagination with safety caps.
- `update(entity, data, where)`: update matching records safely.
- `delete(entity, where)`: delete matching records safely.
- `count(entity, where=None)`: count matching records.
- `aggregate(...)`: backend-aware aggregation for SQL and MongoDB.
- `begin() / commit() / rollback() / transaction()`: transaction control.
- `ping() / close()`: lifecycle and health checks.
- `uexecute(uql)`: execute UQL through backend-specific parameterized translation.
- `create_relationship(...) / find_related(...) / shortest_path(...)`: graph-specific helpers.
- `create_collection(...) / upsert_vector(...) / search_similar(...)`: vector-specific helpers.
- `table(entity)`: returns a fluent QueryBuilder for chainable queries.

Full docs live in the codebase docstrings and examples.

## Query Builder DSL

DBDuck includes a fluent Query Builder API for constructing queries with method chaining:

```python
from DBDuck import UDOM

db = UDOM(url="sqlite:///app.db")

# Fluent query building
users = db.table("users").where(active=True).order("name").limit(10).find()
user = db.table("users").where(id=1).first()
count = db.table("users").where(role="admin").count()

# Ordering: plain field is ASC, -field is DESC
db.table("users").order_by("name").find()
db.table("users").order_by("-created_at").find()

# Field projection
db.table("users").select("id", "name", "email").find()

# Pagination
db.table("users").page(2, 25).find()
db.table("users").find_page(page=2, page_size=25)

# Comparison operators
db.table("users").where_gt(age=18).find()           # age > 18
db.table("users").where_gte(age=21).find()          # age >= 21
db.table("users").where_lt(age=65).find()           # age < 65
db.table("users").where_in("role", ["admin", "mod"]).find()

# Mutations
db.table("users").where(id=1).update({"name": "Updated"})
db.table("users").where(id=1).delete()
db.table("users").create({"name": "New User", "email": "new@example.com"})

# Aggregation
db.table("orders").group_by("status").metrics(total="count").aggregate()
db.table("orders").group_by("status").metrics(total="count(*)").having("total >= 3").aggregate()

# Check existence
if db.table("users").where(email="test@example.com").exists():
    print("User exists")

# Clone for reuse
base = db.table("users").where(active=True)
admins = base.clone().where(role="admin").find()
regular = base.clone().where(role="user").find()
```

### Query Builder Across Backends

The Query Builder gives every backend the same entry point and terminal method
shape. Core equality filters, ordering, pagination, projection, and CRUD flows
are shared; graph and vector operations expose backend-specific helpers. SQL
currently has the deepest advanced lookup support (`where_gt`, `where_in`,
null checks, joins, and aggregate `having` comparisons).

```python
# SQL (SQLite, MySQL, PostgreSQL, SQL Server)
sql_db = UDOM(url="postgresql+psycopg2://username:pass@localhost/app")
sql_db.table("users").where(active=True).order("name").limit(10).find()

# NoSQL (MongoDB)
mongo_db = UDOM(db_type="nosql", db_instance="mongodb", url="mongodb://localhost:27017/app")
mongo_db.table("profiles").where(active=True).find()
mongo_db.table("orders").group_by("status").metrics(total="count").aggregate()

# Graph (Neo4j)
graph_db = UDOM(db_type="graph", db_instance="neo4j", url="bolt://localhost:7687")
graph_db.table("User").where(name="Alice").find()
graph_db.table("User").find_related(id="u1", rel_type="FOLLOWS", direction="out")
graph_db.table("User").create_relationship("u1", "FOLLOWS", "User", "u2")

# Vector (Qdrant)
vector_db = UDOM(db_type="vector", db_instance="qdrant", url="http://localhost:6333")
vector_db.table("embeddings").where(category="tech").search_similar([0.1, 0.2, 0.3], top_k=5)
vector_db.table("embeddings").upsert_vector("v1", [0.1, 0.2, 0.3], {"label": "test"})
```

## CLI
```bash
$env:DATABASE_URL="sqlite:///app.db"
dbduck makemigrations --module myapp.models --message "init users"
dbduck migrate --direction up
dbduck ping
dbduck shell
dbduck inspect --entity users
dbduck version
```

For production use, set `DATABASE_URL` or `DBDUCK_DATABASE_URL` and keep the URL out of CLI args.
`dbduck makemigrations` resolves modules relative to the current working directory by default, so running it from your project root makes `--module models` work for local apps. Use `--project-dir` if your models live elsewhere.
`dbduck migrate` also runs from the project directory, so a relative SQLite URL like `sqlite:///app.db` creates `app.db` in your app folder, not inside the installed DBDuck package.
On first use, `dbduck makemigrations` and `dbduck migrate` automatically create a project-local `migrations/sql` workspace if it does not exist yet.
For MySQL, PostgreSQL, and SQL Server, install the matching driver extra before running CLI migrations.
If you switch an app from one SQL backend to another, regenerate the app's `migrations/sql` folder before running migrations on the new backend.

For SQL backends, `dbduck` can infer the backend from the URL, so `--type` and `--instance` are optional.
CLI output is quiet by default and colorized for easier scanning in the terminal.

## UModel
```python
from DBDuck import UDOM, UModel

class User(UModel):
    __entity__ = "users"
    __sensitive_fields__ = ["password"]
    id: int
    email: str
    password: str

User.bind(UDOM(url="sqlite:///app.db"))
User.migrate()
user = User(id=1, email="user@example.com", password="password")
user.save()
print(User.find_one(where={"id": 1}).to_dict())
print(User.find_one(where={"id": 1}).verify_secret("password", "password"))
```

### UModel with Query Builder

UModel also supports the fluent Query Builder via `Model.query()`:

```python
from DBDuck import UDOM, UModel

class User(UModel):
    __entity__ = "users"
    id: int
    name: str
    role: str
    active: bool

User.bind(UDOM(url="sqlite:///app.db"))
User.migrate()

# Fluent queries returning typed model instances
users = User.query().where(active=True).order("name").find()  # list[User]
user = User.query().where(id=1).first()                       # User | None
count = User.query().where(role="admin").count()              # int

# UModel fields can be passed as query attributes
users = User.query().where({User.active: True}).where_gte(User.id, 10).select(User.id, User.name).order_by(User.name).find()
recent = User.query().order_by(-User.id).limit(10).find()
totals = User.query().group_by(User.role).metrics(total="count(*)").having("total >= 3").aggregate()

# Or use plain column-name strings when the model is already known
users = User.query().where(active=True).select("id", "name").order_by("-id").find()
totals = User.query().group_by("role").metrics(total="count(*)").having("total >= 3").aggregate()

# Joined/relation columns use dotted names
rows = User.query().join("Orders", on=("id", "user_id")).select("name", "Orders.id").order_by("-Orders.id").find()
print(rows[0]["Orders.id"])

# Chaining with comparison operators
adults = User.query().where_gte(age=18).where_lt(age=65).find()

# Clone for reusable base queries
active = User.query().where(active=True)
admins = active.clone().where(role="admin").find()
users = active.clone().where(role="user").find()

# Mutations
User.query().where(id=1).update({"name": "Updated"})
User.query().where(id=1).delete()

# Pagination with model instances
page = User.query().find_page(page=2, page_size=25)
for user in page["items"]:  # Each item is a User instance
    print(user.name)
```

For SQL-backed models, `UModel.migrate()` creates the table if missing and tracks additive column migrations in `dbduck_schema_migrations`.

### Date and time fields

`DateTime` and `DateTimeField` store native Python `datetime` values. They accept ISO-8601 input and return a `datetime` when models are read back. SQL-backed models create native date/time columns when the table is created or migrated.

```python
from DBDuck import Column, DateTimeField, Integer, UModel

class AuditEvent(UModel):
    id = Column(Integer, primary_key=True)
    happened_at = Column(DateTimeField, nullable=False)
    created_at = Column(DateTimeField(auto_now_add=True), nullable=False)
    updated_at = Column(DateTimeField(auto_now=True), nullable=False)

event = AuditEvent(id=1, happened_at="2026-11-04T09:30:00")
event.save()

assert event.happened_at.year == 2026
assert event.created_at is not None       # set when the instance is created
assert event.updated_at is not None       # refreshed on every save/update
```

### Auto-increment integer keys

Use `auto=True` for an integer primary key generated by the SQL database:

```python
class Product(UModel):
    id = Column(Integer, auto=True)
    name = Column(String, nullable=False)

product = Product(name="DBDuck Mug")
product.save()
assert product.id == 1
```

This maps to SQLite integer primary keys, MySQL `AUTO_INCREMENT`, PostgreSQL identity/serial columns, and SQL Server `IDENTITY` columns. `auto=True` is only valid for integer fields.

You can also migrate multiple models together:

```python
db = UDOM(url="sqlite:///app.db")
db.migrate_models(User, Order, Product)
```

For production-style SQL schema changes, prefer Alembic via the CLI:

```bash
$env:DATABASE_URL="sqlite:///app.db"
dbduck makemigrations --module myapp.models --message "add user age"
dbduck migrate --direction up
```

For external projects:

```bash
cd <project-dir>
$env:DATABASE_URL="sqlite:///app.db"
dbduck makemigrations --module models --message "init"
```

### Model relations

Declare relations with `ForeignKey` and the `ManyToOne`, `OneToOne`, `OneToMany`, and `ManyToMany` descriptors, then resolve them from an instance with `related()` (single record) and `many_related()` (collection):

```python
from DBDuck import (
    UDOM, UModel, Column, Integer, String,
    ForeignKey, ManyToOne, OneToOne, OneToMany, ManyToMany,
)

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

class Tag(UModel):
    class Meta:
        db_table = "tags"
    id = Column(Integer, primary_key=True)
    name = Column(String, nullable=False)

class InvoiceTag(UModel):  # through table
    class Meta:
        db_table = "invoice_tags"
    id = Column(Integer, primary_key=True)
    invoice_id = Column(Integer, nullable=False)
    tag_id = Column(Integer, nullable=False)

Customer.invoices = OneToMany(Invoice, foreign_key="customer_id", local_key="id")
Invoice.tags = ManyToMany(Tag, through=InvoiceTag, from_key="invoice_id", to_key="tag_id")

invoice = Invoice.find_one(where={"id": 1})

# Single related record (ForeignKey / ManyToOne / OneToOne)
owner = invoice.related("customer")        # by relation name
owner = invoice.related("customer_id")     # or by the foreign-key column

# Many related records (OneToMany / ManyToMany)
customer = Customer.find_one(where={"id": 1})
invoices = customer.many_related("invoices")  # OneToMany
tags = invoice.many_related("tags")           # ManyToMany

# Equivalent UDOM delegates for a model instance
owner = db.related(invoice, "customer")
invoices = db.many_related(customer, "invoices")

# Query-chain eager loading (v0.5.0)
invoices = Invoice.query().related("customer").find()
customers = Customer.query().many_related("invoices").find()
tagged = Invoice.query().many_related("tags").first()
```

On model instances, `related()` and `many_related()` accept a relation name, a foreign-key column
name, or the descriptor itself. `OneToMany` resolves its children in a single filtered query. `ManyToMany`
reads the through table once, then fetches every target with one batched `IN (...)` query — two
queries total no matter how many rows link, instead of one query per link (no N+1). The same
relations are also readable as plain attributes (`customer.invoices`, `invoice.tags`), which use
the same resolution.

On `Model.query()`, `related()` uses a SQL `LEFT JOIN` for `ManyToOne` and `OneToOne` relations,
while `many_related()` batches children with `IN (...)` queries across the complete result set.
This is the equivalent of Django's `select_related()` and `prefetch_related()`: no parent-by-parent
N+1 queries, and already-loaded relation attributes read from the instance cache. Query-builder
`related()` uses a named relation attribute such as `"customer"`, rather than the scalar
foreign-key field such as `"customer_id"`.

## Deployment

Install the package and the backend driver extras your app uses:

```bash
pip install "dbduck[mysql]"      # MySQL
pip install "dbduck[postgres]"   # PostgreSQL
pip install "dbduck[mssql]"      # SQL Server
pip install "dbduck[mongo]"      # MongoDB
pip install "dbduck[all]"        # All optional backends
```

For local development from a source checkout, create a virtual environment and install the project in editable mode:

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# macOS/Linux: source .venv/bin/activate
python -m pip install -U pip
python -m pip install -e .
```

Set database URLs through environment variables instead of hard-coding credentials:

```powershell
$env:DATABASE_URL="mysql+pymysql://username:pass@localhost:3306/app"
```

For SQL production deployments:

1. Define models with `UModel`.
2. Run `dbduck makemigrations --module yourapp.models --message "change name"`.
3. Review the generated migration in `migrations/sql`.
4. Run `dbduck migrate --direction up`.
5. Keep `admin_mode=True` only for trusted schema/database-object management code.

## Errors
- DBDuck maps backend failures to DBDuck exceptions:
  - `ConnectionError`
  - `QueryError`
  - `TransactionError`
- Query errors include the real backend message to make debugging faster.
- Connection errors remain classified as `ConnectionError`.
- Use `--debug-errors` in `dbduck shell` if you want the full underlying traceback while debugging locally.

## Security
- Parameterized SQL and parameterized Cypher generation.
- UQL string hardening for `FIND`, `CREATE`, and `DELETE`.
- Mongo operator-injection blocking.
- Identifier validation across entities, fields, labels, and relationship types.
- BCrypt hashing for sensitive fields.
- `verify_secret()` helper for BCrypt validation.
- Structured logging without raw SQL or user secrets in normal logs.
- Custom exception hierarchy with real query-error messages.
- Security audit logging for blocked operations.
- Per-caller rate limiting support.

## Roadmap
DBDuck 0.5.0 delivers the hardened SQL core, Mongo support, Neo4j graph support, Qdrant vector support, AsyncUDOM, the CLI, UModel attribute queries, model relations (`ForeignKey`, `ManyToOne`, `OneToOne`, `OneToMany`, `ManyToMany`) with batched, N+1-safe to-many resolution, friendly aggregate `having()` comparisons, `-field` descending ordering, and UModel-driven Alembic migrations.
Next up: deeper vector backends, richer schema migration workflows, Redis and DynamoDB adapters, and first-class observability hooks.

## Contributing
Issues, discussions, and pull requests are welcome.
See [CONTRIBUTING.md](CONTRIBUTING.md) for development setup and contribution guidelines.
