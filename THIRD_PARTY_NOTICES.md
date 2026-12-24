# Third-party notices

js-redis-server is under the MIT license (see [LICENSE](LICENSE)). The texts
that `COMMAND DOCS` answers (summaries, complexities, history, arguments) are
copied from the `src/commands/*.json` files of Redis and Valkey. In the
repository they are in `src/core/compatibility/command-docs-data.ts`, written by
`scripts/generate-command-docs.ts`, and in
`src/core/compatibility/command-docs-uncaptured.ts` (`REDIS_82`, `REDIS_84` and
`VALKEY_81`, whose replies `tests/fixtures/command-docs-uncaptured.json` holds); in
the package they are part of the bundles under `dist/`.

| Constant    | Copied from  | License of the source                                                                                   |
| ----------- | ------------ | ------------------------------------------------------------------------------------------------------- |
| `REDIS_70`  | Redis 7.0.15 | BSD-3-Clause, [below](#redis-up-to-72)                                                                  |
| `REDIS_72`  | Redis 7.2.4  | BSD-3-Clause, [below](#redis-up-to-72)                                                                  |
| `REDIS_74`  | Redis 7.4.4  | RSALv2 or SSPLv1: [LICENSE.txt of 7.4.4](https://github.com/redis/redis/blob/7.4.4/LICENSE.txt)         |
| `REDIS_80`  | Redis 8.0.0  | RSALv2, SSPLv1 or AGPLv3: [LICENSE.txt of 8.0.0](https://github.com/redis/redis/blob/8.0.0/LICENSE.txt) |
| `REDIS_82`  | Redis 8.2.3  | RSALv2, SSPLv1 or AGPLv3: [LICENSE.txt of 8.2.3](https://github.com/redis/redis/blob/8.2.3/LICENSE.txt) |
| `REDIS_84`  | Redis 8.4.0  | RSALv2, SSPLv1 or AGPLv3: [LICENSE.txt of 8.4.0](https://github.com/redis/redis/blob/8.4.0/LICENSE.txt) |
| `VALKEY_80` | Valkey 8.0.0 | BSD-3-Clause, [below](#valkey)                                                                          |
| `VALKEY_81` | Valkey 8.1.0 | BSD-3-Clause, [below](#valkey)                                                                          |
| `VALKEY_90` | Valkey 9.0.0 | BSD-3-Clause, [below](#valkey)                                                                          |

`REDIS_72` is complete. Every other constant holds only the entries and fields
that differ from the version it is derived from, so the constants from
`REDIS_74` to `REDIS_84` hold only what those releases changed or added, and
`REDIS_82`, `REDIS_84` and `VALKEY_81` only a few of their new subcommands.

## Redis up to 7.2

The `COPYING` file of Redis 7.2.4 (the one of 7.0.15 is identical):

```text
Copyright (c) 2006-2020, Salvatore Sanfilippo
All rights reserved.

Redistribution and use in source and binary forms, with or without modification, are permitted provided that the following conditions are met:

    * Redistributions of source code must retain the above copyright notice, this list of conditions and the following disclaimer.
    * Redistributions in binary form must reproduce the above copyright notice, this list of conditions and the following disclaimer in the documentation and/or other materials provided with the distribution.
    * Neither the name of Redis nor the names of its contributors may be used to endorse or promote products derived from this software without specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
```

## Valkey

The `COPYING` file of Valkey 9.0.0:

```text
# License 1

SPDX-License-Identifier: BSD-3-Clause

BSD 3-Clause License

Copyright (c) 2024-present, Valkey contributors
All rights reserved.

Redistribution and use in source and binary forms, with or without modification, are permitted provided that the following conditions are met:

    * Redistributions of source code must retain the above copyright notice, this list of conditions and the following disclaimer.
    * Redistributions in binary form must reproduce the above copyright notice, this list of conditions and the following disclaimer in the documentation and/or other materials provided with the distribution.
    * Neither the name of the copyright holder nor the names of its contributors may be used to endorse or promote products derived from this software without specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.

# License 2

BSD 3-Clause License

Copyright (c) 2006-2020, Redis Ltd.
All rights reserved.

Redistribution and use in source and binary forms, with or without modification, are permitted provided that the following conditions are met:

    * Redistributions of source code must retain the above copyright notice, this list of conditions and the following disclaimer.
    * Redistributions in binary form must reproduce the above copyright notice, this list of conditions and the following disclaimer in the documentation and/or other materials provided with the distribution.
    * Neither the name of Redis nor the names of its contributors may be used to endorse or promote products derived from this software without specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
```
