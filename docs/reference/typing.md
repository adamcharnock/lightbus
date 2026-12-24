Specifying type hints allows Lightbus to validate
data types in both incoming and outgoing messages.

Type hints are used to create your bus' [schema], which is shared
across your entire bus.

## Typing syntax for RPCs

You can provide typing information for Remote Procedure Calls using
regular Python type hinting:

```python3
import lightbus

class AuthApi(lightbus.Api):

    class Meta:
        name = 'auth'

    def check_password(self, username: str, password: str) -> bool:
        return username == 'admin' and password == 'secret'
```

This will:

* Ensure the received `username` parameter is a string
* Ensure the received `password` parameter is a string
* Ensure the returned value is a boolean

This behaviour can be configured via the [`validate` configuration option](configuration.md#api-config).

## Typing syntax for events

Typing information for events is different to that for RPCs.
Firstly, events do not provide return values. Secondly, event
parameters are specified differently:

```python3
# auth_service/bus.py
from lightbus import Api, Event, Parameter


class AuthApi(Api):
    # WITHOUT types
    user_created = Event(parameters=('username', 'email', 'is_admin'))

    # WITH types
    user_updated = Event(parameters=(
        Parameter('username', str),
        Parameter('new_email', str),
        Parameter('is_admin', bool, default=False),
    ))

    class Meta:
        name = 'auth'
```

This will:

* Ensure the received `username` parameter is a string
* Ensure the received `new_email` parameter is a string
* Ensure the received `is_admin` parameter is a boolean, if there is one

The default makes `is_admin` optional, and is shown in the schema. **It is not filled in.** If the event is
fired without `is_admin`, listeners do not get this parameter. So they need a default too:

```python3
def handle_user_updated(event, username, new_email, is_admin=False):
    ...
```

`Optional[...]` allows the value `None`, but does not make a parameter optional. For
this, also add `default=None`.

This behaviour can be configured via the [`validate` configuration option](configuration.md#api-config).

## Type hints which are not checked

* **`X | None` on Python 3.10 to 3.13.** Lightbus neither checks nor converts values with a type hint such as
  `str | None` or `int | str`. Use `Optional[str]` or `Union[int, str]` instead. Python 3.14 has no such problem.
* **`from __future__ import annotations`.** In a module with this import, the type hints of RPCs are missing in the
  schema. So parameters and results are not checked, but values are still converted. Do not use
  this import in modules which define APIs or a `__to_bus__` method. The parameters of events are not affected.

Values for a `Union` of several types are checked, but not converted.

## Data structures

In addition to built-in types, Lightbus can derive typing information from
the following data structures:

* Named Tuples
* Dataclasses
* Any class defining the `__to_bus__` and `__from_bus__` methods

For each of these data structures Lightbus will:

* Encode values as JSON objects (i.e. dictionaries), or as whatever `__to_bus__` returns
* Use the structure's type hints in generating the JSON schema...
* ... and therefore validate incoming/outgoing objects against this schema

### NamedTuple example

```python
# bus.py
from lightbus import Api
from typing import NamedTuple


class User(NamedTuple):
    username: str
    name: str
    email: str
    is_admin: bool = False

class AuthApi(Api):

    class Meta:
        name = 'auth'

    def get_user(self, username: str) -> User:
        return ...
```


### Dataclass example

Lightbus supports [dataclasses](https://www.python.org/dev/peps/pep-0557/) 
in the same way as it supports [named tuples](#namedtuple-example). For example:

```python3
# bus.py
from lightbus import Api
from dataclasses import dataclass

@dataclass()
class User():
    username: str
    name: str
    email: str
    is_admin: bool = False

class AuthApi(Api):

    class Meta:
        name = 'auth'

    def get_user(self, username: str) -> User:
        return ...
```


### Custom class example

Lightbus can also work with classes of any type provided that:

1. The class defines a `__from_bus__(cls, value)` class method, which returns an instance of the class.
   If `value` is a dict, it will be best-effort cast to the class' type annotations before `__from_bus__` 
   is invoked.
2. The class defines a `__to_bus__(self)` method which both annotates its return type, and returns a value 
   suitable for serialising on the bus.


```python3
from lightbus import Api


class User:
    username: str
    name: str
    email: str
    is_admin: bool = False

    def do_something(self):
        pass

    @classmethod
    def __from_bus__(cls, value):
        user = cls()
        user.username = value["username"]
        user.name = value["name"]
        user.email = value["email"]
        user.is_admin = value.get("is_admin", False)
        return user

    def __to_bus__(self) -> dict:
        return dict(
            username=self.username,
            name=self.name,
            email=self.email,
            is_admin=self.is_admin,
        )


class AuthApi(Api):

    class Meta:
        name = 'auth'

    def get_user(self, username: str) -> User:
        return ...
```

[schema]: schema.md

