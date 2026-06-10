# rgwbench

RADOS Gateway / Swift-compatible object storage benchmark tool.

## Authentication

`rgwbench` needs a Swift account endpoint and an auth token. Provide them with
flags or environment variables:

```sh
export RGW_URL="$(openstack catalog show swift -f json | jq -r '.endpoints[] | select(.interface == "public") | .url')"
export RGW_TOKEN="$(openstack token issue -f value -c id)"
```

## Examples

Upload generated objects:

```sh
go run . upload --container rgwbench-test --create --size 20k --number 20000 --thread 100
```

Check object count and total bytes:

```sh
go run . check --container rgwbench-test
```

Download objects and discard the data after measuring:

```sh
go run . download --container rgwbench-test --thread 64
```

Clean up test data and remove the container:

```sh
go run . clean --container rgwbench-test --bulk --remove
```

Run the built-in benchmark matrix:

```sh
go run . auto --format text --output rgwbench-summary.txt
```
