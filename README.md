# Deker Server Adapters

This repository contains [Deker](https://github.com/openweathermap/deker) engine storage adapter
plugin package that provides support for accessing data remotely stored on
[OpenWeather](https://openweathermap.org) managed Deker server infrastructure.

Please refer to Deker [documentation](https://docs.deker.io) for more details.

## How long the client waits for the server

An operation may take on the server as long as its timeout: the `timeout` given to the call, or the
setting of the client (`read_timeout` for a read, `write_lock_timeout` for the other operations). The
client waits for the answer of the server that long and 7 seconds more:

- 5 seconds: a server of a cluster may wait that long on top of the timeout of the operation for the
  other nodes to confirm a change (`RAFT_MEMBERSHIP_TIMEOUT` of the server);
- 2 seconds for the network.

The margin does not slow down the usual answers: the client takes every answer as soon as it comes. It
matters only when the server stays silent: when its time is over, the server answers `504` itself
(`DekerTimeoutError`), and the margin lets the client get that answer instead of giving up a moment
too early with a timeout of its own connection. A deletion or a clearing without `background` waits
without a limit, see below.

## Deletions and the trash

deker-server 3.0.0 deletes in two steps: it moves the data to the trash of its storage, and the data is
no longer available from that moment; then it empties the trash, which frees the disk space. The
deletions of an Array, a VArray or a collection and the clearings of a collection or of a subset send
the `background` argument of DEKER™ to the server:

- `background=False`, the default of DEKER™: the server answers after it emptied the trash. The adapter
  waits for that answer without any time limit, whatever timeout `httpx_conf` gives the http client.
  When the server could not empty the trash, it answers `500` with the message "The data is no longer
  available, but the disk space is not freed completely": the adapter raises `DekerServerError`, but
  the data is deleted. Repeating the deletion answers `404`, which the adapter takes as done, as a local
  storage does; `client.empty_trash()` (`DELETE /trash`) removes the rest.
- `background=True`: the server answers right after the move and empties the trash afterwards; a
  failure of the emptying is seen only in the log and the metrics of the server. The adapter waits
  `write_lock_timeout` of the client and 7 seconds more.

In a cluster `background=False` waits only for the trash of the node that answers: every other node
empties its own trash in the background. A `200` does not mean that the space is freed on every node.

## The errors of the server are the errors of DEKER™

The adapters raise the errors a local storage raises. They read the status and the fields `class` and
`parameters` of the JSON body of the answer, never its text:

| Answer | Error |
|--------|-------|
| `400` with `"class": "DekerArrayAlreadyExistsError"` (a creation) | `DekerArrayAlreadyExistsError` |
| `400` with `"class": "DekerAttributesError"` (a creation, an update of the custom attributes) | `DekerAttributesError`; its `dictionaries` are `primary_attributes` and `custom_attributes` as `parameters` names them |
| `404` naming `collection_name` | `DekerCollectionNotExistsError`; so any `404` of an operation of a collection |
| `404` naming `array_id` or `primary_attributes` | `DekerInstanceNotExistsError` |
| `413` with `"class": "DekerMemoryError"` (a read or a write of a subset too big for the memory of the server) | `DekerMemoryError` with the text of the server; any other `413` is the quota of data points, `DekerDataPointsLimitError` |
| `409`, `423`, `503`, `504` | see the table of the cluster below |
| any other answer | `DekerServerError` |

The text of the error says what the adapter was doing and the message of the server. A deletion of an
Array, a VArray or a collection that is gone already returns `None`, and a lookup by id or by primary
attributes returns `None` on a `404`, as with a local storage. The listing of the Arrays or the VArrays
of a deleted collection and a read, a write or a clearing of a part of a VArray of a deleted collection raise
`DekerCollectionNotExistsError`. An answer whose body is not the JSON the client expects (a proxy, a cut
body) raises `DekerServerError` with the first bytes of the body, never an error of the JSON parser.

The attributes of an Array or a VArray go to the server and come back in the form DEKER™ writes into its
metadata on the disk: a datetime as its ISO string, a complex number as its string (`"(1+2j)"`), a NumPy
number as a Python number, a tuple as a list. The client reads the attributes of an answer back as the
types of the schema.

### Known limitations

A part of a VArray that was deleted from a live collection gives no error through the server: a read
returns the fill value and a clearing does nothing, because the client asks the server about the Arrays
of that part, not about the VArray itself. With a local storage the same operations raise
`DekerInstanceNotExistsError`. A write to a part of a deleted VArray fails: the server refuses to create
its Arrays, and the adapter raises `DekerVSubsetError`.

When the whole collection is deleted, a read, a write and a clearing of a part of its VArray raise
`DekerCollectionNotExistsError`, as with a local storage.

## Working with a cluster

The client reads the configuration of the cluster from `/ping` and sends every request to the node
of its array. The answers that are special to a cluster:

| Answer | What it means | What the adapter does | What the caller does |
|--------|---------------|-----------------------|----------------------|
| `412` with the configuration | The configuration of the client is stale: the cluster was resized | Takes the new configuration; sends a request of an Array, of the data of a VArray and a lookup once more, to the node of the new configuration, and repeats a read of the metadata of a VArray; raises `InvalidConfigHash` for any other request (a collection, the creation, the custom attributes and the deletion of a VArray, the listing); a body that is not a complete configuration raises `DekerClusterError` and changes nothing | Repeats the operation after `InvalidConfigHash` |
| `421` with the configuration | A change of the metadata went to a node that is not the leader | Takes the new configuration and sends the request once more to the leader; a body that is not a complete configuration raises `DekerClusterError` and changes nothing | Nothing |
| `423` | The array is held by another process longer than the write lock timeout of the server (a deletion: a writer changes the array that long) | Raises `DekerLockError` | Repeats later |
| `503` with `Retry-After` | The cluster cannot take the request now: no leader (`Retry-After: 1`), a rebalancing (`10`), the node is out of sync (`5`), the limit of the server (`1`) | Raises `DekerClusterError`, its `retry_after` holds the seconds of `Retry-After`; a write of a subset of a VArray raises `DekerVSubsetError` of DEKER™ with the refusals of its Arrays in `errors` | Waits `retry_after(error)` seconds and repeats |
| `502` of the leader, or no connection to it | The RAFT instance of the leader is down: its gateway answers `502`, or the connection is not made; the request did not reach the RAFT | Reads the configuration again from `/ping` of the other nodes of the RAFT and takes the new leader; raises `DekerClusterError` with `retry_after` 1 | Waits `retry_after(error)` seconds and repeats: the request goes to the new leader |
| `504` | A read took longer than its timeout, or the cluster did not confirm a change in time: the change may still be applied | Raises `DekerTimeoutError`; in a cluster, for a request to the leader, reads the configuration again as for a `502` | Checks the state before repeating a change |

The adapter never repeats a request on its own, except for the two cases of the table. A rebalancing
of the cluster may last for hours, and `Retry-After: 10` is the interval to ask again, not the time
left. A loop of the caller:

```python
import time

from deker.errors import DekerBaseApplicationError
from deker_server_adapters import retry_after

for _ in range(360):
    try:
        varray[...].update(data)
        break
    except DekerBaseApplicationError as error:
        seconds = retry_after(error)
        if seconds is None:
            raise
        time.sleep(seconds)
```

One loop serves an Array and a VArray. A write of a VArray goes Array by Array, a request each, so
the refusals of the server (`503`) come inside `DekerVSubsetError` of DEKER™, in its `errors`.
`retry_after(error)` gives the seconds of `DekerClusterError`, and of `DekerVSubsetError` whose every
failed Array was refused so the longest of them; the Arrays written already are written once more
with the same data, which changes nothing. Anything else, which is not to be repeated as it is (a
refusal without `Retry-After`, a group with other errors in it, any other error), gives `None` and
goes on to the caller.

The leader of the cluster takes the changes of the collections and of the VArrays. When its RAFT
instance stops, its gateway answers `502`, or the connection to it is not made: the request did not
reach the RAFT. The client reads the configuration again from `/ping` of the other nodes of the RAFT,
one by one, 5 seconds each, until one answers with it, and raises `DekerClusterError` with
`retry_after` 1, as for a cluster without a leader: the loop above repeats the operation, and it goes
to the new leader. Until the RAFT elects one, the configuration still names the old leader or no node
gives it: the refusal is the same, and the loop asks again. The answer of the leader lost after the
request was sent (`504`, a read that timed out, a connection dropped) may come after the change was
applied: the client reads the configuration again all the same, so the next operation goes to the new
leader, but the error stays as it was, `DekerTimeoutError` or the error of httpx, and `retry_after`
gives `None`. A cancelled operation sends no ping. The requests of the Arrays and the reads that go
to the nodes by their addresses are not affected: they pass to the next node as before.

During the whole rebalancing, the move of the arrays and the removal of their old copies alike, the
server answers `503` to every deletion and clearing (of an Array, a VArray, a collection or a
subset), to `DELETE /trash`, to the writes of the data of the subsets, to the creation of an Array and
to the update of the custom attributes of an Array. The reads, the creation of a collection or a
VArray and the update of the custom attributes of a VArray are served. The state of the cluster is the
`cluster_status` of `/ping`.
