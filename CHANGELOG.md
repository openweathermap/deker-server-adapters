# Changelog

All notable changes to deker-server-adapters, the HTTP client adapters of [DEKER™](https://github.com/openweathermap/deker)
for deker-server, are listed here, release by release, newest first. Only production releases are
listed. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), the versions
follow [Semantic Versioning](https://semver.org/).

## [2.0.0]

Released together with DEKER™ 2.0.0; requires `deker>=2,<3` and `deker-tools>=2,<3`.

### Breaking changes

- `create()` of the array adapters takes an `Array` or a `VArray` and returns it. The dict form
  moved to `create_from_dict()`, which warns about its deprecation; `create(dict)` still delegates
  to it, so the old code keeps working until 3.0.0.
- `get_id_by_primary_attributes(primary_attributes, schema)` of the array adapters, required by the
  adapter interface of DEKER™ 2.0.0: the id of an array by the same request as the whole array.
- `get_by_primary_attributes` and `get_id_by_primary_attributes` raise `DekerFilterError` before any request
  unless the attributes are exactly the primary attributes of the schema.
- The data of an update are validated and converted before they are sent, by the rules of the
  local write in DEKER™ 2.0.0: Python numbers, lists and tuples are converted to the dtype of the
  collection when every value fits, NumPy arrays and scalars must match the dtype exactly, a
  number fills the whole region. A wrong value raises `DekerValidationError` on the client instead
  of a server error or a silent write.
- The hash ring and the key of an array on it moved to `deker_tools.hash_ring`: the modules
  `deker_server_adapters.hash_ring` and `deker_server_adapters.utils.hashing` are removed, import `HashRing`,
  `get_hash_key` and the other functions from deker-tools. The placement of the arrays on the nodes is the
  same. A ring without nodes or an array without a key raises `HashRingError` of the adapters, instead of
  returning `None`; the ring is generic over the node type.
- The adapter interfaces are generic over the path and the array type (`deker` 2.0.0); the
  methods of a closed context raise `DekerAdapterClosedError`.
- The errors of the locks of DEKER™ reach the client as the same errors: a held array (a `423`
  of the server: a writer holds it, or readers hold it for the whole write lock timeout) raises
  `DekerLockError` with the message of the server on a lookup, a read, a write, a clear, a delete
  and an update of the attributes; a VArray written partly (a `409` of the server: some of its
  Arrays could not be written, the others are written) raises `DekerVSubsetError` with the
  message of the server and no causes, as the local adapters do.
- A stale configuration of the cluster is a `412` of the server, not a `409`. The client takes the new
  configuration from the answer. A request sent to the node of an array by the hash ring (every operation
  of an Array, a read or a write of the data of a VArray, a lookup by id or by primary attributes) is sent
  once more, to the node of the new configuration, and a read of the metadata of a VArray is repeated;
  any other request (the operations of a collection, the creation, the custom attributes and the deletion
  of a VArray, the listing of the arrays) raises `InvalidConfigHash`, and the caller repeats the operation.
- A `404` of the server to an operation of an Array or a VArray raises the error of DEKER™ the local
  adapters raise, instead of `DekerServerError`, by the `parameters` of the answer, never by its text:
  naming `collection_name` (the collection does not exist, for instance deleted by another client),
  `DekerCollectionNotExistsError`; naming `array_id` or `primary_attributes` and not `collection_name`
  (the Array or the VArray does not exist), `DekerInstanceNotExistsError`. So on a creation, a read of the
  metadata or of the data, a write, a clear and an update of the custom attributes. A lookup by
  id or by primary attributes still returns `None` on a `404`, and the operations of a collection still
  raise `DekerCollectionNotExistsError`; any other `404` stays `DekerServerError`. Every
  `DekerCollectionNotExistsError` and `DekerInstanceNotExistsError` of the adapters says what the adapter was doing
  and the message of the server, for instance `Couldn't clear the collection weather: Collection weather not found`;
  the operations of a collection raised it with an empty text.
- A deletion of an Array, a VArray or a collection that is gone already returns `None`, as with the local adapters,
  instead of raising: the `404` of the server naming `array_id`, `primary_attributes` or `collection_name` (for a
  collection, `collection_name`) is a success of the deletion. A `404` that names none of them still raises.
- A `400` of the server to a creation of an Array or a VArray or to an update of its custom attributes raises the
  error of DEKER™ the local adapters raise, by the `class` field of the answer, never by its text:
  `"class": "DekerArrayAlreadyExistsError"` (the array exists already) raises `DekerArrayAlreadyExistsError`,
  `"class": "DekerAttributesError"` (the attributes do not fit the schema) raises `DekerAttributesError` whose
  `dictionaries` are `primary_attributes` and `custom_attributes` as the `parameters` of the answer name them, in
  this order. Both say what the adapter was doing and the message of the server; any other `400` stays
  `DekerServerError`. Needs deker-server 3.0.0, which sends the field.
- Every operation of the adapters that waits for a lock takes keyword-only `timeout` and `token`
  (`deker` 2.0.0): `create`, `create_from_dict`, `read_data`, `update`, `clear` and
  `update_meta_custom_attributes` of the array adapters, `create` of the collection adapter. The deletions
  take `background`, `_empty_trash` and `token` and no `timeout`: `delete` of the array adapters, `delete`
  and `clear` of the collection adapter; `clear` of the array adapters takes `background` and
  `_empty_trash` too, `delete_all_by_vid` of the Array adapter takes `token`. `make_request` and
  `request_in_cluster` take a keyword-only `token`.
- The deletion of an Array, a VArray or a collection and the clearing of a collection or of a subset send
  the `background` query parameter of deker-server 3.0.0 instead of a `timeout` (a clearing of a subset
  keeps its `timeout`): `true` - the server answers right after it moved the data to its trash,
  `false` (the default of DEKER™) - after it emptied the trash. A server before 3.0.0 does not know it.
- An argument that is not given is left out instead of passed as `None`: `DekerServerError` and its
  subclasses without a response take no `response` (the `message` defaults to an empty string),
  `make_request` and `request_in_cluster` without extra arguments of the
  request take no `request_kwargs`, and without a list for the failures no `failures`.

### Added

- Timeouts and cancellation of DEKER™ 2.0.0. The timeout given to an operation goes to the server as the
  `timeout` query parameter; an operation without one sends none, and the server applies its own default.
  The http client waits for the answer as long as the operation may take, that is its timeout or the
  setting of the client (`read_timeout` for a read, `write_lock_timeout` for the other operations), and
  7 seconds more: 5 for the wait of a cluster for the confirmation of its command and 2 for the network,
  so the client gets the `504` of the server rather than a cut connection. The http client
  without an operation (the ping and the configuration of the cluster) keeps its own timeout.
- The token of the operation is checked before every request, and in a cluster before the request to
  every Array and every node: a cancelled operation sends no more requests. A write closes the start flag
  of its token right before its first changing request, so a write that is sent goes to its end;
  `delete_all_by_vid` closes it before the first deletion.
- On connection the client takes the timeouts the server reports in its ping: the defaults of the server
  become `read_timeout` and `write_lock_timeout` of the client, the limits of the server are kept in the
  context as `timeout_limits`, for the logs. An older server reports none, and the settings stay as they
  are; timeouts that are not positive integer numbers of seconds raise `DekerServerError`.
- A timeout the server cut down to its limit (the `X-Deker-Timeout-Capped` header) is logged as a warning
  with the seconds asked and the seconds applied.
- `empty_trash` of the collection adapter calls `DELETE /trash` of the server with `background`; the
  array adapters leave the emptying to the server, which empties its trash after each removal.
- `get_by_id` and `get_by_primary_attributes` take keyword-only `for_deletion` (`deker` 2.0.0) and ignore
  it: the server reads the metadata for a deletion its own way.
- `deker_server_adapters.retry_after(error)`: the seconds to wait before repeating an operation the
  server refused for the moment, or `None`. It gives `retry_after` of `DekerClusterError` when it is a
  positive whole number, and for `DekerVSubsetError` of DEKER™ whose `errors` (DEKER™ 2.0.0) are all
  such refusals the longest of them: a write of a VArray goes Array by Array, and the refusals of its
  Arrays come inside the group. Anything else gives `None`: a refusal without `Retry-After`, a group
  without errors or with other errors in it, `DekerLockError`, any other error. The README shows one
  retry loop for an Array and a VArray with it.
- A cluster finds its new leader when the RAFT instance of the old one is down. A request to the leader (a
  change of a collection or of a VArray, `empty_trash`) that its gateway answers with `502`, or whose
  connection is not made (`ConnectError`, `ConnectTimeout`), did not reach the RAFT: the client reads the
  configuration of the cluster again from `/ping` of the other nodes of the RAFT, one by one, 5 seconds
  each, takes the first complete one as it takes the configuration of a `412` (the leader, the base url,
  the hash of the configuration) and raises `DekerClusterError` with `retry_after` 1, so the retry loop of
  the README repeats the operation on the new leader. When no node gives a configuration or it still names
  the old leader, the refusal is the same. Before, such a request raised `DekerServerError` (`502`) or the
  error of httpx, and every next one went to the old leader until it came back. An answer of the leader
  lost after the request was sent (`504`, `ReadTimeout`, `ReadError`, `RemoteProtocolError`) may come after
  the change was applied: the client reads the configuration again too, but raises the same error as before,
  and `retry_after` gives `None` for it. The token of the operation is checked before every ping. A single
  server and the requests to the nodes by their addresses (the Arrays, the reads of the metadata of a VArray
  and of a collection, the listings) are not affected.

### Changed

- Reading an array streams the response into a NumPy array of the expected shape, chunk by
  chunk: the peak memory is the array plus one chunk, not two copies of the data. The length of
  the response is checked against the shape of the slice. A failed response is still read at once,
  so the errors and the switch between the nodes work as before.
- The slice of a request is serialised by `deker_tools.slices.slices_to_str` instead of a private
  helper.
- The hash of a key is computed from the bytes directly, with the same result; a failed request is
  logged once, in one line with the node and the reason, instead of being printed to stderr and
  logged; its traceback is logged at the DEBUG level only.
- A failed healthcheck names the servers that did not answer and the reason for each one, or the
  server and the status it answered with, instead of a chain of tracebacks.
- Clear error messages for a server response that is a dict and for an unread stream; an unused
  node traversal method is removed; the test of the client iteration that was marked as expected
  to fail runs again.
- The deletion of an Array, a VArray or a collection, the clearing of a collection and `empty_trash`
  wait for the answer of the server `write_lock_timeout` of the client and 7 s more with
  `background=True`, and without any limit with `background=False`, whatever timeout `httpx_conf` gives
  the http client.
- The deletion of a VArray is one request: the client no longer lists the Arrays of the collection and
  deletes them one by one, the server deletes them with the VArray; `delete_all_by_vid` sends nothing.
- The clearing of a collection reads the answer of the server by the common rules: `200` is done, `404`
  raises `DekerCollectionNotExistsError`, `503` raises `DekerClusterError` and `504`
  `DekerTimeoutError`, as for the other operations, instead of `DekerServerError`.
- An idle connection of the http client is dropped after 60 seconds, before the server drops it
  (75 seconds), and an idempotent request (GET, HEAD, PUT, DELETE) whose connection the server
  closed meanwhile is sent once more over a new connection. This closes the `Connection reset by
  peer` errors between requests of a long session. The limits of the client can still be set
  through `httpx_conf`.

- The status of an Array during a rebalancing is read from
  `/collection/{name}/array/by-id/{id}/status` of the data node, a read under the `read` scope: the
  `cluster` scope of the user is not needed for writes during a rebalancing any more.

- A `503` of the server is `DekerClusterError` with the phrase of the server and `retry_after`, the
  seconds of its `Retry-After` header (`None` when the server sent none); the message is logged with
  the node. The adapters never retry a node on their own; a read of the metadata still falls over to
  the other nodes of the cluster, as before. The collection adapter raises the same errors as the
  array adapters for 423, 409 and 503.
- A `504` of the server, the read timeout of the operation is over, raises `DekerTimeoutError` of
  DEKER™ instead of `DekerTimeoutServer`, on every route of the arrays. `DekerTimeoutServer` stays for a
  server that does not answer in time (a timeout of the http client). The creation of an array raises
  the same errors as the other operations for 423, 409, 503 and 504; an operation whose node did not
  answer raises `DekerServerError` with what the adapter was doing.

### Fixed

- `DekerServerError` and its subclasses (`DekerClusterError`, `DekerTimeoutServer`, `HealthcheckError`)
  survive `pickle` and `copy`: the copy is of the same class with the same message, text, `args` and
  `retry_after`. Before, they were made again with the message in place of the response
  and failed with `AttributeError`, so they could not cross the processes. The error keeps no
  response, only the message made of it, so nothing of the answer is lost.
- A clearing of a subset sends the JSON body `[]` with `Content-Type: application/json`; a write still sends the bytes
  of the region as `application/octet-stream`. Before, both went as `application/octet-stream`, and a server that told
  a clearing by the body alone took a write whose bytes are `[]` (0x5B 0x5D: two `uint8` or `int8` cells with 91 and
  93, one `int16` or `uint16` cell with 23899) for a clearing: it filled the region with the fill value and answered
  `200`, the data was lost silently. deker-server 3.0.0 tells a clearing by both the body and its type and needs
  this client or a newer one: the clearing of an earlier beta of the client, the bytes `[]`, is data for it, refused
  with `400` as data of the wrong size, or, for a region of exactly two bytes, written as such (91 and 93 into two
  `uint8` cells). An older server clears by the body `[]` whatever its type, so it serves the clearings of this
  client, but still takes such a write for a clearing.
- The attributes of an Array or a VArray go to the server in the form DEKER™ writes into its metadata
  (`serialize_attribute_value`): a complex number as its string, a NumPy number as a Python number, a datetime as
  its ISO string, a tuple as a list; before, a creation or an update of the custom attributes with a `complex`,
  `np.complex128`, `np.float32` or `np.int64` attribute failed with `TypeError: Object of type complex is not JSON
  serializable` and sent nothing. The attributes of an answer are read back as the types of the schema, as from
  the metadata on the disk. A lookup by the primary attributes puts a tuple into the path as DEKER™ reads it back:
  a NumPy number inside it as a Python number, a list as a tuple. Needs deker-server 3.0.0, which reads and answers
  the attributes in the same form.
- The listing of the Arrays or the VArrays of a deleted collection raises `DekerCollectionNotExistsError`: before,
  the listing of the Arrays gave nothing, as if the node had not answered, and the listing of the VArrays raised
  `DekerServerError`. A read, a write and a clearing of a part of a VArray of a deleted collection raise
  `DekerCollectionNotExistsError` too: before, the read gave the fill value and the clearing did nothing. The
  client tells a deleted collection by the `404` naming `collection_name` in its `parameters`. A node that could
  not list the Arrays is still skipped with a warning; any other failed listing of the VArrays is read by the
  common rules (`503` is `DekerClusterError`, `504` `DekerTimeoutError`, the others `DekerServerError` as before). A
  lookup by id or by primary attributes in a deleted collection still returns `None`, as with a local storage.
- A `413` of the server with the `class` `DekerMemoryError` (a subset too big for the memory of the server)
  raises `DekerMemoryError` of DEKER™ with the text of the server, as the same subset raises locally; before, it
  was `DekerServerError`. The `413` of the quota of data points is still `DekerDataPointsLimitError`.
- The bytes of a write and of a clearing go to httpx as `content`: as `data`, httpx 0.28 warned with a
  `DeprecationWarning` on every write.
- A write of a VArray (creation, custom attributes, deletion) after the leader of the cluster changed
  is repeated on the new leader; before, the retry went to the old leader and failed with the same
  421 answer.
- An error answer of the server whose body is not UTF-8 (a proxy, a cut body) raises the error of deker for its status,
  as a body that is not JSON does, and a 400 to a creation of a collection with such a body is `DekerServerError`;
  before, they failed with `UnicodeDecodeError` or `JSONDecodeError`.
- A body the client cannot read no longer fails with an error of Python (`JSONDecodeError`, `UnicodeDecodeError`,
  `KeyError`, `TypeError`, `AttributeError`): a `200` whose body is not the JSON expected (the metadata of an array
  or a collection, the id of an array, the list of the arrays or of the collections) raises `DekerServerError` with
  what the adapter was doing and the first bytes of the body; a `412` or a `421` whose body is not a complete
  configuration of the cluster raises `DekerClusterError` (`Server responded with wrong config. It is not a complete
  cluster config`) and the configuration of the client stays; a `413` whose body is not such JSON raises
  `DekerDataPointsLimitError`; a ping whose JSON is not an object is no configuration.
- The ping of a cluster with an incomplete configuration says so; before, it said
  `No last-modified header found in response.`
- The errors raised while the client handles an error of the JSON parser (the ping, `create_from_dict`) are raised
  without the chained traceback of the parser.
- In a cluster a refusal by a quota of the user reaches the caller: a `429` raises `DekerRateLimitError` and a `413`
  of the quota of data points `DekerDataPointsLimitError`, with the limits of the server, as on a single server, and
  no other node is asked, since the quota belongs to the user, not to the node. A `412` or a `421` without a
  complete configuration of the cluster raises its `DekerClusterError` there too. Before, a cluster took these
  answers for a node that did not answer, asked the next node for a request of metadata and raised
  `DekerServerError` without the reason (`Couldn't read the array`, `Couldn't get the collection`).

### Internals and tooling

- The messages of the log are formatted only when they are written.
- `ClusterConfig` keeps the nodes of the RAFT in `raft`; `HttpxClient.request` takes the method and the url
  by name and a keyword-only `token`, which the adapters pass for the requests to the leader.
- `server_body`, the reader of the JSON object of an answer, moved from `base` to `errors`, so the http client
  reads the answers the same way as the adapters; `base` still imports it.
- The build moved from poetry to uv, ruff and pydoclint replace black, flake8, isort and darglint;
  `make ci`, `make test-matrix`, `make install-matrix`; `py.typed`, no type-check suppressions;
  100% test coverage required; tests in random order; `pytest-timeout` in the dev dependencies.

## [1.2.0] - 2026-11-11

### Added

- Python 3.13 and 3.14 are supported.
- NumPy 2 is supported (`numpy>=1.26,<3`).

### Changed

- `httpx>=0.28.1,<1` (was `^0.27`), which brings `h11` 0.16 with the fix of CVE-2025-43859; the
  other dependency ranges are widened to the current majors; the dev and docs tooling is updated.
- `pytest-httpx` is a dev dependency, not a runtime one.
- CI runs the tests on every supported Python.

### Removed

- Python 3.9. Pin `deker-server-adapters<1.2` to stay on it.

## [1.0.9] - 2025-12-11

### Added

- The cluster config carries the storage of a node and the cluster status.
- The `Last-Modified` header of the cluster config is kept and sent with the requests, so a node
  can tell a stale client.

### Changed

- The data is sent as `application/octet-stream`.

### Fixed

- The plugins of the httpx client; a circular import in the typing.

## [1.0.8] - 2024-07-05

### Fixed

- The array read from a response was not writable: the buffer is copied into a `bytearray`.

## [1.0.7] - 2024-07-03

### Added

- The cluster configuration is read from the server at start: the nodes with their ids, hosts and
  ports, the leader and the mode. The leader is chosen by the config, not by the first node.
- A single-server entrypoint: the same adapter works with one server and with a cluster.

### Changed

- The status of a response is checked on create, update and delete, and `DekerServerError` names
  the failed operation.
- `httpx` updated and its deprecations fixed.

### Fixed

- `get()` of a missing array returns `None` instead of failing.

## [1.0.6] - 2024-05-17

### Fixed

- `create()` failed on a response without an id; it raises `DekerServerError` with a clear
  message now.

## [1.0.5] - 2024-04-16

### Added

- `HashRingError`; the hash ring is refactored, and the hash key of an array is computed from its
  primary attributes in one place.
- The cluster mode is detected by the healthcheck of the server and configures the context.

## [1.0.4] - 2024-03-06

### Added

- A hash ring chooses the node for an array in the cluster mode; the node for a request is picked
  at random among the nodes.

### Fixed

- Two different arrays could get the same id: the ids come from `deker.tools.array.get_id`.
- Listing the collections of a single server asked the cluster nodes.

## [1.0.3] - 2023-11-21

### Fixed

- Reading a single number from a response failed on the truth value of a NumPy array.

## [1.0.2] - 2023-11-20

### Added

- The cluster mode: a URI with several servers, requests are retried on the other nodes.

## [1.0.1] - 2023-08-31

### Changed

- HTTP/1 is the default protocol version.
- `deker` version requirement updated.

## [1.0.0] - 2023-08-18

The pilot release of deker-server-adapters.

[2.0.0]: https://github.com/openweathermap/deker-server-adapters/compare/v1.2.0...v2.0.0
[1.2.0]: https://github.com/openweathermap/deker-server-adapters/compare/v1.0.9...v1.2.0
[1.0.9]: https://github.com/openweathermap/deker-server-adapters/compare/v1.0.8...v1.0.9
[1.0.8]: https://github.com/openweathermap/deker-server-adapters/compare/v1.0.7...v1.0.8
[1.0.7]: https://github.com/openweathermap/deker-server-adapters/compare/v1.0.6...v1.0.7
[1.0.6]: https://github.com/openweathermap/deker-server-adapters/compare/v1.0.5...v1.0.6
[1.0.5]: https://github.com/openweathermap/deker-server-adapters/compare/v1.0.4...v1.0.5
[1.0.4]: https://github.com/openweathermap/deker-server-adapters/compare/v1.0.3...v1.0.4
[1.0.3]: https://github.com/openweathermap/deker-server-adapters/compare/v1.0.2...v1.0.3
[1.0.2]: https://github.com/openweathermap/deker-server-adapters/compare/v1.0.1...v1.0.2
[1.0.1]: https://github.com/openweathermap/deker-server-adapters/compare/v1.0.0...v1.0.1
[1.0.0]: https://github.com/openweathermap/deker-server-adapters/releases/tag/v1.0.0
