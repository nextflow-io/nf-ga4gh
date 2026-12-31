/*
 * Copyright 2013-2024, Seqera Labs
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package nextflow.ga4gh.drs.config

import groovy.transform.CompileStatic
import nextflow.config.spec.ConfigOption
import nextflow.config.spec.ConfigScope
import nextflow.config.spec.ScopeName
import nextflow.script.dsl.Description

/**
 * Configuration options for the DRS file system.
 */
@CompileStatic
@ScopeName('drs')
@Description('''
The `drs` scope configures access to GA4GH Data Repository Service (DRS) servers.
''')
class DrsConfig implements ConfigScope {

    @ConfigOption
    @Description('''
    Bearer token sent on every DRS request. Takes precedence over `username` and `password`.
    ''')
    String accessToken

    @ConfigOption
    @Description('''
    Basic authentication username.
    ''')
    String username

    @ConfigOption
    @Description('''
    Basic authentication password.
    ''')
    String password

    @ConfigOption
    @Description('''
    Scheme used to contact the DRS metadata API: `https` or `http` (default: `https`).
    ''')
    String metadataScheme
}
