# iceaxe

![Iceaxe Logo](https://raw.githubusercontent.com/piercefreeman/iceaxe/main/media/header.png)

![Python Version](https://img.shields.io/python/required-version-toml?tomlFilePath=https%3A%2F%2Fraw.githubusercontent.com%2Fpiercefreeman%2Ficeaxe%2Frefs%2Fheads%2Fmain%2Fpyproject.toml) [![Test status](https://github.com/piercefreeman/iceaxe/actions/workflows/test.yml/badge.svg)](https://github.com/piercefreeman/iceaxe/actions)

A modern, fast ORM for Python. We have the following goals:

- 🏎️ **Performance**: We want to exceed or match the fastest ORMs in Python. We want our ORM
to be as close as possible to raw-[asyncpg](https://github.com/MagicStack/asyncpg) speeds. See the "Benchmarks" section for more.
- 📝 **Typehinting**: Everything should be typehinted with expected types. Declare your data as you
expect in Python and it should bidirectionally sync to the database.
- 🐘 **Postgres only**: Leverage native Postgres features and simplify the implementation.
- ⚡ **Common things are easy, rare things are possible**: 99% of the SQL queries we write are
vanilla SELECT/INSERT/UPDATEs. These should be natively supported by your ORM. If you're writing _really_
complex queries, these are better done by hand so you can see exactly what SQL will be run.

Iceaxe is used in production at several companies. It's also an independent project. It's compatible with the [Mountaineer](https://github.com/piercefreeman/mountaineer) ecosystem, but you can use it in whatever
project and web framework you're using.

For comprehensive documentation, visit [https://iceaxe.sh](https://iceaxe.sh).

To auto-optimize your self hosted Postgres install, check out our new [autopg](https://github.com/piercefreeman/autopg) project.

## Installation

If you're using poetry to manage your dependencies:

```bash
uv add iceaxe
```

Otherwise install with pip:

```bash
pip install iceaxe
```

## Usage

Define your models as a `TableBase` subclass:

```python
from iceaxe import TableBase

class Person(TableBase):
    id: int
    name: str
    age: int
```

TableBase is a subclass of Pydantic's `BaseModel`, so you get all of the validation and Field customization
out of the box. We provide our own `Field` constructor that adds database-specific configuration. For instance, to make the
`id` field a primary key / auto-incrementing you can do:

```python
from iceaxe import Field

class Person(TableBase):
    id: int = Field(primary_key=True)
    name: str
    age: int
```

Structured JSON values and per-model identifier types also work naturally in table definitions:

```python
from typing import NewType
from uuid import UUID

from iceaxe import Field, TableBase
from pydantic import BaseModel

PersonId = NewType("PersonId", UUID)
OrganizationId = NewType("OrganizationId", UUID)

class Preferences(BaseModel):
    theme: str
    notifications: bool

class Organization(TableBase):
    id: OrganizationId = Field(primary_key=True)

class Person(TableBase):
    id: PersonId = Field(primary_key=True)
    organization_id: OrganizationId
    preferences: Preferences = Field(is_json=True)

person_id = PersonId(UUID("12345678-1234-5678-1234-567812345678"))
organization_id = OrganizationId(UUID("87654321-4321-6789-4321-678943216789"))
preferences = Preferences(theme="dark", notifications=True)

Person(id=person_id, organization_id=organization_id, preferences=preferences)
Person(id=organization_id, organization_id=person_id, preferences=preferences)  # type checker error
```

`Field(is_json=True)` will round-trip Pydantic models through a JSON column. `NewType` identifiers
are stored using their underlying Postgres type, so `PersonId` and `OrganizationId` are both UUID
columns while static type checkers can still flag accidentally swapped IDs.

Prefer `NewType` for identifiers used only for static type checking: values remain ordinary UUIDs,
avoiding subclass reconstruction for every selected ID while retaining normal Pydantic model
validation. Simple subclasses of types like `UUID`, `str`, `int`, `date`, and `datetime` are also
supported when you need a distinct runtime class. Reads return subclass instances, which adds
conversion and allocation work. See [choosing an identifier type](docs/guides/relationships/page.mdx#choosing-an-identifier-type)
for the performance and runtime tradeoffs.

Okay now you have a model. How do you interact with it?

Databases are based on a few core primitives to insert data, update it, and fetch it out again.
To do so you'll need a _database connection_, which is a connection over the network from your code
to your Postgres database. The `DBConnection` is the core class for all ORM actions against the database.

```python
from iceaxe import DBConnection
import asyncpg

conn = DBConnection(
    await asyncpg.connect(
        host="localhost",
        port=5432,
        user="db_user",
        password="yoursecretpassword",
        database="your_db",
    )
)
```

The Person class currently just lives in memory. To back it with a full
database table, we can run raw SQL or run a migration to add it:

```python
await conn.conn.execute(
    """
    CREATE TABLE IF NOT EXISTS person (
        id SERIAL PRIMARY KEY,
        name TEXT NOT NULL,
        age INT NOT NULL
    )
    """
)
```

### Magic Migrations

For local development or side projects, you can use `magic_migrate` to automatically sync your database schema with your models:

```python
await conn.magic_migrate("my_project")
```

If you want to limit the sync to a subset of tables or label the generated revision, you can also pass
`models=[...]` and `message="..."`.

This will:
1. Compare your current database schema against your model definitions
2. Generate a migration file if changes are detected
3. Apply all pending migrations

The migration files are written to your package's `migrations/` folder, giving you a history of schema changes.

**Recommended workflow for production:**

While `magic_migrate` is convenient for rapid local iteration, we recommend a more controlled approach before merging to production:

1. Iterate freely during development using `magic_migrate`
2. Before merging, reset your database to the production schema state
3. Run `uv run migrate generate` once to generate a single, clean migration file
4. Commit this migration file with your PR

This ensures your production migrations are clean and reviewable, while still giving you the speed of automatic migrations during development.

### Inserting Data

Instantiate object classes as you normally do:

```python
people = [
    Person(name="Alice", age=30),
    Person(name="Bob", age=40),
    Person(name="Charlie", age=50),
]
await conn.insert(people)

print(people[0].id) # 1
print(people[1].id) # 2
```

Because we're using an auto-incrementing primary key, the `id` field will be populated after the insert.
Iceaxe will automatically update the object in place with the newly assigned value.

### Updating data

Now that we have these lovely people, let's modify them.

```python
person = people[0]
person.name = "Blice"
```

Right now, we have a Python object that's out of state with the database. But that's often okay. We can inspect it
and further write logic - it's fully decoupled from the database.

```python
def ensure_b_letter(person: Person):
    if person.name[0].lower() != "b":
        raise ValueError("Name must start with 'B'")

ensure_b_letter(person)
```

To sync the values back to the database, we can call `update`:

```python
await conn.update([person])
```

If we were to query the database directly, we see that the name has been updated:

```
id | name  | age
----+-------+-----
  1 | Blice |  31
  2 | Bob   |  40
  3 | Charlie | 50
```

But no other fields have been touched. This lets a potentially concurrent process
modify `Alice`'s record - say, updating the age to 31. By the time we update the data, we'll
change the name but nothing else. Under the hood we do this by tracking the fields that
have been modified in-memory and creating a targeted UPDATE to modify only those values.

### Selecting data

To select data, we can use a `QueryBuilder`. For a shortcut to `select` query functions,
you can also just import select directly. This method takes the desired value parameters
and returns a list of the desired objects.

```python
from iceaxe import select

query = select(Person).where(Person.name == "Blice", Person.age > 25)
results = await conn.exec(query)
```

If we inspect the typing of `results`, we see that it's a `list[Person]` objects. This matches
the typehint of the `select` function. You can also target columns directly:

```python
query = select((Person.id, Person.name)).where(Person.age > 25)
results = await conn.exec(query)
```

This will return a list of tuples, where each tuple is the id and name of the person: `list[tuple[int, str]]`.

We support most of the common SQL operations. Just like the results, these are typehinted
to their proper types as well. Static typecheckers and your IDE will throw an error if you try to compare
a string column to an integer, for instance. A more complex example of a query:

```python
query = select((
    Person.id,
    FavoriteColor,
)).join(
    FavoriteColor,
    Person.id == FavoriteColor.person_id,
).where(
    Person.age > 25,
    Person.name == "Blice",
).order_by(
    Person.age.desc(),
).limit(10)
results = await conn.exec(query)
```

As expected this will deliver results - and typehint - as a `list[tuple[int, FavoriteColor]]`

For the common "fetch the first matching model or fail" case, use `.one()`:

```python
from iceaxe import NoObjectFound

try:
    person = await conn.exec(
        select(Person)
        .where(Person.id == 1)
        .one()
    )
except NoObjectFound:
    person = None
```

`.one()` only applies to a single full-model select like `select(Person)`. It adds `LIMIT 1`,
returns a single `Person` instead of `list[Person]`, and raises `NoObjectFound` if the query
returns no rows.

When a query fails, Iceaxe raises `IceaxeQueryError` with the SQL text and variables attached to
the exception message while still preserving the original asyncpg exception type.

## Typed notifications

Declare a shared channel with a Pydantic payload annotation, publish objects with
`await conn.notify(channel, message)`, and receive validated objects through
`async with listener.listen(channel) as messages`. Channels support model types
and named `Annotated` discriminated unions, with static typing on both sides.
See [Listen & Notify](docs/api/listen-notify/page.mdx)
for a complete example and delivery semantics.

## Production

Note that underlying Postgres connection wrapped by `conn` will be alive for as long as your object is in memory. This uses up one
of the allowable connections to your database. Your overall limit depends on your Postgres configuration
or hosting provider, but most managed solutions top out around 150-300. If you need more concurrent clients
connected (and even if you don't - connection creation at the Postgres level is expensive), you can adopt
a load balancer like `pgbouncer` to better scale to traffic. Notification listeners require
a dedicated direct connection or PgBouncer session pooling; `LISTEN` does not work with
transaction pooling. Publishing with `notify()` works with either pooling mode.

For most `LISTEN` use cases, we recommend two separate underlying connections to the
same database: your usual PgBouncer connection for querying or polling data and
publishing notifications, and a long-lived direct or session-pooled connection for
listening. Wrap each in its own lightweight `DBConnection`. This keeps the listener
registered and outside transactions while the query connection fetches or updates
data. The [Listen & Notify guide](docs/api/listen-notify/page.mdx) shows this setup.

It's also worth noting the absence of request pooling in this initialization. This is a feature of many ORMs that lets you limit
the overall connections you make to Postgres, and re-use these over time. We specifically don't offer request
pooling as part of Iceaxe, despite being supported by our underlying engine `asyncpg`. This is a bit more
aligned to how things should be structured in production. Python apps are always bound to one process thanks to
the GIL. So no matter what your connection pool will always be tied to the current Python process / runtime. When you're deploying onto a server with multiple cores, the pool will be duplicated across CPUs and largely defeats the purpose of capping
network connections in the first place.

## Benchmarking

We have basic benchmarking tests in the `__tests__/benchmarks` directory. To run them, you'll need to execute the pytest suite:

```bash
uv run pytest -m integration_tests
```

Current benchmarking as of October 11 2024 is:

|                   | raw asyncpg | iceaxe | external overhead                             |   |
|-------------------|-------------|--------|-----------------------------------------------|---|
| TableBase columns | 0.098s      | 0.093s |                                               |   |
| TableBase full    | 0.164s      | 1.345s | 10%: dict construction | 90%: pydantic overhead |   |

## Development

If you update your Cython implementation during development, you'll need to re-compile the Cython code. This can be done with
a simple uv sync.

```bash
uv sync
```
