[![CI](https://github.com/DiamondLightSource/dls-tiled/actions/workflows/ci.yml/badge.svg)](https://github.com/DiamondLightSource/dls-tiled/actions/workflows/ci.yml)
[![Coverage](https://codecov.io/gh/DiamondLightSource/dls-tiled/branch/main/graph/badge.svg)](https://codecov.io/gh/DiamondLightSource/dls-tiled)

[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://www.apache.org/licenses/LICENSE-2.0)

# dls_tiled

Tiled server with Diamond Light Source plugins

The upstream [Tiled](https://blueskyproject.io/tiled/) server image
(`ghcr.io/bluesky/tiled`) with Diamond Light Source plugins added to its
environment. Tiled itself is unmodified; the image is a drop-in replacement for
the upstream one in the [bluesky tiled helm chart](https://github.com/bluesky/tiled/tree/main/helm/tiled).

What            | Where
:---:           | :---:
Source          | <https://github.com/DiamondLightSource/dls-tiled>
Docker          | `docker run ghcr.io/diamondlightsource/dls-tiled:latest`
Releases        | <https://github.com/DiamondLightSource/dls-tiled/releases>

## Plugins

Plugins are FastAPI routers. Enable one by listing it under `routers:` in the
tiled server config.

### `dls_tiled.visr:visr_router`

`GET /api/v1/binned/{uid}` bins a ViSR scan into a 2-D image on the server and
returns the mean `RedTotal`, `GreenTotal` and `BlueTotal` in each bin as
matrices with one row per y bin and one column per x bin (`null` where no point
landed), the bin edges as `x_limits` and `y_limits`, and `n_points`/`n_total`,
the points used so far and the points the scan will have (`null` without a
spec). Positions come from the recorded readbacks, or from the ScanSpec
setpoints in the run's start document with `setpoints=true`.

Unless `width`/`height` or a full `xmin`/`xmax`/`ymin`/`ymax` range are given,
the bins follow the scan's setpoint grid from its spec (one cell per setpoint,
fixed from the first poll), provided the spec lays its points out on a grid
(any size, down to a line or a single point) and the recorded positions lie on
it. Positions that are off the grid by a constant
amount per axis (as fly scans currently record them) are first shifted onto it
by the median of each point's position minus its setpoint, and the shift is
returned as `position_offset`. Otherwise numpy's default 10×10 over the data.
Other query parameters: `x_dim_index`, `y_dim_index` and the repeatable
`slice_dim=dim:center:thickness`.

A file still behind the catalog is retried briefly and then answered with 503
and `Retry-After`. Identical requests share one result for a short while and
carry an `ETag`, so a repeated poll of an unchanged image gets a `304`.

| Environment variable | Default | |
|---|---|---|
| `DLS_TILED_VISR_NOT_READY_RETRIES` | `3` | retries before answering 503 |
| `DLS_TILED_VISR_NOT_READY_RETRY_DELAY` | `0.2` | seconds between those retries |
| `DLS_TILED_VISR_CACHE_SECONDS` | `0.5` | how long a result is shared; `0` turns sharing off |
| `DLS_TILED_VISR_MAX_GRID_CELLS` | `100000` | largest scan grid used by default |

```yaml
routers:
  - dls_tiled.visr:visr_router
```

Ported from Hiran Wijesinghe's [visr-tiled](https://github.com/hyperrealist/visr-tiled).

## DLS access policy

`dls_tiled.policy:DiamondOpenPolicyAgentAuthorizationPolicy` is a tiled access
policy that delegates every decision to an [Open Policy Agent](https://www.openpolicyagent.org/)
server. Each request sends OPA the user's access token, the token audience and
the node's path in the tree. Reading, creating and modifying nodes need a user
principal; anonymous requests and service principals get a 401.

It goes with the tiled policy in [authz](https://github.com/DiamondLightSource/authz),
which lays the tree out like this:

| Path | Tag | Written by |
| --- | --- | --- |
| `i22` | `i22` | blueapi's service account, beamline and super admins |
| `i22/public/...` | `public` | beamline and super admins |
| `i22/cm12345-1` | `12345-1` | blueapi's service account |
| `i22/cm12345-1/raw/<scan>` | `12345-1` | blueapi's service account |
| `i22/cm12345-1/processed/<uuid>` | `12345-1,p` | users on the visit, see [below](#writing-processed-data-from-a-workflow) |

- reading: OPA returns the tags the user may see on a beamline
  (`allowed_tags_endpoint`); `["*"]` means everything.
- creating a node: OPA returns the tags to store on it (`create_node_endpoint`),
  whatever tags the client asked for.
- changing a node's tags: OPA returns the tags it must have (`modify_node_endpoint`).
- scopes on a node: OPA returns the allowed scopes (`scopes_endpoint`). The
  authenticator's `scopes_map` must allow users the write scopes as well.

Tiled reads registered files as itself rather than as the user. So under
`processed`, files can only be registered by their full path, inside
`visit_directory` for that visit, also after following symbolic links. Under
`public` any local file can be registered, and `raw` isn't restricted. See the
[known limitations](#known-limitations).

Every argument, with the defaults for the optional ones:

```yaml
access_control:
  access_policy: dls_tiled.policy:DiamondOpenPolicyAgentAuthorizationPolicy
  args:
    authorization_provider: http://opa:8181/v1/data/  # OPA data API base URL
    token_audience: account                           # sent to OPA as "audience"
    create_node_endpoint: tiled/user_session
    allowed_tags_endpoint: tiled/user_sessions
    scopes_endpoint: tiled/scopes
    modify_node_endpoint: tiled/modify_session
    visit_directory: /dls/{beamline}/data/*/{visit}   # "*" is one directory, the year
    provider: null
```

This needs the two access policy hooks in [a fork of tiled](https://github.com/ZohebShaikh/tiled/tree/policy-node-location),
which the image is built with.

The endpoints are appended to `authorization_provider` as they are, so it needs
a trailing `/`.

Ported from Zoheb Shaikh's [diamond-tiled](https://github.com/DiamondLightSource/diamond-tiled).

### Writing processed data from a workflow

blueapi creates `i22/cm12345-1/raw` when the visit's first scan is run. Nothing
creates `i22/cm12345-1/processed` in advance: each workflow creates it if it
isn't there yet, then writes its results to a new container inside.

The workflow has to use the access token of a user on the visit. blueapi's
service account can't create `processed` or write to it.

```python
import os

import httpx2
import numpy
from tiled.client import from_uri
from tiled.client.utils import ClientError


class BearerAuth(httpx2.Auth):
    """Use a token we already have. With only a header set, from_uri would still
    ask for a login."""

    def auth_flow(self, request):
        request.headers["Authorization"] = f"Bearer {os.environ['ACCESS_TOKEN']}"
        yield request


# e.g. https://tiled.example.com/api/v1
client = from_uri(os.environ["TILED_URL"], auth=BearerAuth())
visit = client["i22/cm12345-1"]

# Create it and accept a 409, rather than look first: another workflow may be
# doing the same at this moment.
try:
    processed = visit.create_container("processed")
except ClientError as e:
    if e.response.status_code != 409:
        raise
    processed = visit["processed"]

# Without a key, tiled names the container with a new uuid
result = processed.create_container(metadata={"raw": "<uid of the scan>"})

# Either send tiled the data...
result.write_array(numpy.ones((2, 3)), key="sum")
```

or leave it in a file that the workflow wrote to the visit's directory, and
register that:

```python
from tiled.structures.array import ArrayStructure
from tiled.structures.core import StructureFamily
from tiled.structures.data_source import Asset, DataSource, Management

result.new(
    StructureFamily.array,
    [
        DataSource(
            structure_family=StructureFamily.array,
            structure=ArrayStructure.from_array(numpy.ones((2, 3))),
            mimetype="application/x-hdf5",
            parameters={"dataset": "entry/sum"},
            management=Management.external,
            assets=[
                Asset(
                    data_uri="file://localhost/dls/i22/data/2026/cm12345-1/processed/sum.h5",
                    is_directory=False,
                    parameter="data_uris",
                    num=0,
                )
            ],
        )
    ],
    key="sum-from-file",
)
```

Don't pass `access_tags`. Every node is tagged, but the server chooses the tag
from the node's path and ignores the client's. What can go wrong:

| Response | Reason |
| --- | --- |
| `KeyError` for the visit | the user isn't on the visit, or it has no scans yet |
| 403 creating `processed` | the token isn't that of a user on the visit, or `scopes_map` doesn't allow users to write |
| 403 registering a file | it isn't the full path of a file in the visit's directory |

### Known limitations

Access to files:

- **Beamlines are kept apart by file permissions, not by this policy.** Run one
  tiled per beamline, with only that beamline's data mounted and only its groups
  (see `beamlines` in `Charts/tiled/values.yaml`). A tiled that can read several
  beamlines' files lets an admin of one publish another's under `public`.
- **Files are only checked when they are registered.** A user on a visit can
  register a path in it and afterwards make that a symbolic link to another visit
  on the same beamline. Tiled follows it, so that user, and everyone else on
  their visit, can read the other visit's file. An external link inside an HDF5
  file isn't checked against the visit either. Both take a deliberate act by
  someone who can write to the visit's directory, and are limited to what that
  beamline's tiled can read.

Using the tree:

- **Registered HDF5 and Zarr files can't be browsed as containers** by ordinary
  users: listing or opening what is inside gives a 500. Register the datasets
  in them as arrays instead, as in the example above.
- **`processed` isn't checked to be a container.** A user who writes an array or
  table with the key `processed` to the visit blocks its workflows. Nobody has the
  scope to delete it through tiled, so that takes a change to the database.
- **Visits have to be written without leading zeros.** `cm12345-01` is accepted,
  but gets its own folder, tagged `12345-01`, which the visit's users can't see.
- **The proposal code isn't checked**, since authz only has the number.
  `zz12345-1` gets its own folder, which users on `cm12345-1` can see.
- **A beamline's folder is only visible to users if authz knows the beamline** by
  exactly that name. Otherwise only super admins see what is in it.

## Helm chart

`Charts/tiled` is a generic Helm chart for the image, published on each tag to
`oci://ghcr.io/diamondlightsource/charts/tiled`. The chart version and appVersion
are both the git tag, and appVersion is the default image tag.

```bash
helm install tiled oci://ghcr.io/diamondlightsource/charts/tiled --version X.Y.Z
```

Plugins are off by default; see the `config.routers` comment in
`Charts/tiled/values.yaml`. The `TILED_SINGLE_USER_API_KEY` environment variable
is read from the optional secret `tiled-secrets`.

### Postgres databases

Tiled uses postgres for the catalog (`tiled`), the authentication database
(`auth`) and tabular data storage (`data`). Until this is done by an init
container in the chart, create and initialize them by hand.

Create the databases from the postgres pod:

```bash
kubectl exec -it tiled-testing-postgres-77669bf4c5-t8jmc -n tiled-staging -- psql -U postgres
```

```sql
CREATE DATABASE tiled;
CREATE DATABASE auth;
CREATE DATABASE data;
```

Then start a throwaway tiled pod, exec into it and create the tables:

```bash
kubectl run tiled-init -n tiled-staging --image=ghcr.io/bluesky/tiled:0.2.23 \
  --restart=Never --command \
  -- sleep infinity
kubectl exec -it tiled-init -n tiled-staging -- bash
```

```bash
export POSTGRESQL_PASSWORD="password"

tiled catalog init --if-not-exists postgresql+asyncpg://postgres:${POSTGRESQL_PASSWORD}@tiled-testing-postgres:5432/tiled

tiled admin initialize-database postgresql+asyncpg://postgres:${POSTGRESQL_PASSWORD}@tiled-testing-postgres:5432/auth

kubectl delete pod tiled-init -n tiled-staging --now
```

## Logging

tiled's default logging config has no handler for the plugin loggers, so their
INFO messages are dropped. The image includes `/deploy/log_config.yml`, which is
tiled's default plus the `dls_tiled` loggers. Select it by overriding the
container command, e.g. with the tiled helm chart:

```yaml
args: [tiled, serve, config, --host, 0.0.0.0, --port, "8000", --scalable,
       --log-config, /deploy/log_config.yml]
```

## Tiled version

`TILED_VERSION` at the top of the `Dockerfile` selects the upstream release.
The image build fails if installing the plugins would change that version.
