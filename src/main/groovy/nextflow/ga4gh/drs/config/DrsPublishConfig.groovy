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
import nextflow.script.dsl.Description

/**
 * Configuration options for registering published files with a DRS server.
 */
@CompileStatic
class DrsPublishConfig implements ConfigScope {

    @ConfigOption
    @Description('''
    DRS server to register each published file with: a host name with an optional port. Nothing is registered without it.
    ''')
    String server

    @ConfigOption
    @Description('''
    Only register files whose name matches one of these globs, e.g. `['*.bam', '*.vcf.gz']` (default: every file).
    ''')
    List<String> include

    @ConfigOption
    @Description('''
    Other fields to send for each object, e.g. `description` or `controlled_access`.
    ''')
    Map fields

    @ConfigOption
    @Description('''
    File to write the `drs://` URI and location of each registered file to, as a TSV table.
    ''')
    String index

    @ConfigOption
    @Description('''
    Whether the run fails when a file can't be registered (default: `true`).
    ''')
    Boolean failOnError

    DrsPublishConfig() {}

    DrsPublishConfig(Map opts) {
        server = opts.server
        final globs = opts.include
        include = globs == null ? null : (globs instanceof Collection ? (Collection) globs : [globs]).collect { it.toString() }
        fields = opts.fields as Map ?: [:]
        index = opts.index
        failOnError = opts.failOnError == null ? true : Boolean.valueOf(opts.failOnError.toString())
    }
}
