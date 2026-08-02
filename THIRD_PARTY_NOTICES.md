# Third-party notices

berth is licensed under the MIT License in [LICENSE](LICENSE). This repository does not vendor or
copy third-party source code or assets. A standard build of the shipped executable (`go build
./cmd/berth`) resolves only the Go standard library; it does not link a third-party Go module.

The source tree has test and architecture-check dependencies. This notice records the complete Go
module graph selected from `go.mod` and its transitive requirements by `go list -m all`, including
modules that are resolved transitively but not imported by the normal `go test ./...` package set.
They are identified below so that anyone redistributing a test binary, vendored source, or another
derivative that includes them can retain the applicable notices and license terms.

| Module | Version | Use in this repository | License |
| --- | --- | --- | --- |
| `golang.org/x/tools` | `v0.48.0` | Architecture-lint test support | BSD-style license, Go Authors |
| `golang.org/x/mod` | `v0.38.0` | Transitive support for the architecture-lint test | BSD-style license, Go Authors |
| `golang.org/x/sync` | `v0.22.0` | Transitive support for the architecture-lint test | BSD-style license, Go Authors |
| `pgregory.net/rapid` | `v1.3.0` | Property-model test support | Mozilla Public License 2.0 |
| `github.com/google/go-cmp` | `v0.6.0` | Resolved transitively; not imported by the normal test package set | BSD 3-Clause |
| `github.com/yuin/goldmark` | `v1.4.13` | Resolved transitively; not imported by the normal test package set | MIT License |
| `golang.org/x/net` | `v0.57.0` | Resolved transitively; not imported by the normal test package set | BSD-style license, Go Authors |
| `golang.org/x/sys` | `v0.47.0` | Resolved transitively; not imported by the normal test package set | BSD-style license, Go Authors |
| `golang.org/x/telemetry` | `v0.0.0-20260708182218-49f421fb7959` | Resolved transitively; not imported by the normal test package set | BSD-style license, Go Authors |

## License sources and attributions

### Go Project modules

`golang.org/x/tools`, `golang.org/x/mod`, `golang.org/x/sync`, `golang.org/x/net`,
`golang.org/x/sys`, and `golang.org/x/telemetry` carry the BSD-style license reproduced in their
source distributions, with copyright notices for The Go Authors. The first five also carry the Go
Project patent grant where present in their source distributions. The exact versioned license files
are available from the upstream source repositories:

- [x/tools v0.48.0](https://github.com/golang/tools/blob/v0.48.0/LICENSE)
- [x/mod v0.38.0](https://github.com/golang/mod/blob/v0.38.0/LICENSE)
- [x/sync v0.22.0](https://github.com/golang/sync/blob/v0.22.0/LICENSE)
- [x/net v0.57.0](https://github.com/golang/net/blob/v0.57.0/LICENSE)
- [x/sys v0.47.0](https://github.com/golang/sys/blob/v0.47.0/LICENSE)
- [x/telemetry at `49f421fb7959`](https://go.googlesource.com/telemetry/+/49f421fb7959/LICENSE)

### Rapid

`pgregory.net/rapid v1.3.0` is copyright Gregory Petrosyan and is distributed under the
[Mozilla Public License 2.0](https://github.com/flyingmutant/rapid/blob/v1.3.0/LICENSE). Its source
form is available from the [versioned upstream repository](https://github.com/flyingmutant/rapid/tree/v1.3.0).

Rapid's optional visualization source also includes attribution headers for Bootstrap Reboot v4.1.3
and Normalize.css (MIT License), and for Lucas Beyer's go-colorful implementation (MIT License).
Those headers remain in Rapid's source distribution. They are not copied into berth.

### go-cmp and Goldmark

`github.com/google/go-cmp v0.6.0` is copyright 2017 The Go Authors and uses the
[BSD 3-Clause license](https://github.com/google/go-cmp/blob/v0.6.0/LICENSE).

`github.com/yuin/goldmark v1.4.13` is copyright 2019 Yusuke Inuzuka and uses the
[MIT License](https://github.com/yuin/goldmark/blob/v1.4.13/LICENSE).

The license files linked above are the authoritative terms for their respective components. Anyone
who changes the module graph, vendors dependency source, or distributes an artifact containing a
listed component is responsible for retaining the applicable notices and license text.
