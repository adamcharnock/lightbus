# Behaviour tests

These tests pin down what Lightbus does, seen from outside: what services can call, and what is stored in Redis. They must pass unchanged on every version of Lightbus, so that services on different versions can share a bus.

Each test starts its own Redis server and real `lightbus run` processes. The tests themselves never import Lightbus. That way one suite can test any version, or two versions together.

    pip install pytest pytest-asyncio pytest-timeout pytest-xdist pyyaml redis schedule
    cd behaviour_tests
    pytest -n 8

| Variable                 | Meaning                                              | Default       |
| ------------------------ | ---------------------------------------------------- | ------------- |
| `REDIS_SERVER`           | The Redis program                                    | `redis-server` |
| `LIGHTBUS_WORKER_PYTHON` | Python whose installed Lightbus runs the workers     | this Python   |
| `LIGHTBUS_CLIENT_PYTHON` | Python whose installed Lightbus runs the clients     | this Python   |

Tests marked `questionable` pin down behaviour that looks wrong. Their docstrings say what happens. Change one only on purpose, with a line in the changelog.

The files `expected_*.json` were recorded with version 1.3.0a6. `expected_public_api.json` lists every public name with its parameters.

Tests marked `fixed_after_1_3_0a6` fail on 1.3.0a6. Leave them out with `-m "not fixed_after_1_3_0a6"`.

`python soak.py --minutes 30` is a strain test. It stops and kills workers and restarts Redis at random, and counts every event sent and handled. It needs `psutil` too.
