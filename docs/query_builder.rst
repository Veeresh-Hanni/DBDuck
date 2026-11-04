Query Builder
=============

The fluent query builder provides one chainable API across DBDuck backends.
Core equality filters, ordering, pagination, projection, CRUD terminals, and
backend-specific graph/vector helpers are available through the same
``db.table("entity")`` entry point.

.. code-block:: python

   users = (
       db.table("users")
       .where(active=True)
       .select("id", "name", "age")
       .order("name")
       .limit(20)
       .find()
   )

UModel projections
------------------

``UModel.query()`` returns typed model instances. In 0.4.4 and newer, serializing a
projected model preserves the selected columns exactly:

.. code-block:: python

   users = User.query().select("id", "name", "age").find()
   data = [user.to_dict() for user in users]

   # [{"id": 5, "name": "Ganesh", "age": 28}, ...]

Date and time model fields
--------------------------

``DateTime`` and ``DateTimeField`` accept ISO-8601 strings and normalize them
to Python ``datetime`` objects. ``DateTimeField(auto_now_add=True)`` initializes
a timestamp for new instances; ``DateTimeField(auto_now=True)`` refreshes it on
every model ``save()`` or ``update()``. SQL-backed model tables use native
date/time column types.

UModel relationship loading
---------------------------

In 0.5.0, Django-style ``UModel`` relations can be resolved from instances or
eager-loaded from the model query chain. Use ``related()`` for single-object
relations such as ``ForeignKey``, ``ManyToOne``, and ``OneToOne``. Use
``many_related()`` for ``OneToMany`` and ``ManyToMany`` collections.

.. code-block:: python

   invoices = Invoice.query().related("customer").find()
   print(invoices[0].customer.name)

   customers = Customer.query().many_related("invoices").find()
   print(customers[0].invoices)

   invoice = Invoice.query().many_related("tags").first()
   print([tag.name for tag in invoice.tags])

The same relation names work on individual model instances:

.. code-block:: python

   invoice.related("customer")
   customer.many_related("invoices")

Common operations
-----------------

- Filters: ``where()``, ``where_or()``, ``where_in()``, ``where_gt()`` and related lookups.
- Projection: ``select()``.
- Ordering and pagination: ``order()``, ``limit()``, ``offset()``, ``page()`` and ``find_page()``.
- Terminals: ``find()``, ``first()``, ``count()``, ``exists()``, ``update()`` and ``delete()``.

Backend notes
-------------

Advanced lookup suffixes such as ``__gt`` and ``__in`` are fully exercised by
the SQL adapters. MongoDB and graph backends support the shared table API and
their backend-specific helpers, with deeper lookup parity tracked for the next
minor release.
