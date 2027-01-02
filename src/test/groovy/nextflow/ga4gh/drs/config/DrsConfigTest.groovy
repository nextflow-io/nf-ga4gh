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

import nextflow.config.ConfigMap
import nextflow.config.ConfigValidator
import nextflow.config.parser.v1.ConfigParserV1
import nextflow.config.parser.v2.ConfigParserV2
import org.junit.Rule
import spock.lang.Specification
import spock.lang.Unroll
import test.OutputCapture

/**
 * Unit tests for {@link DrsConfig}: Nextflow finds it through the plugin's
 * extension points, and warns about any {@code drs} option it doesn't declare.
 */
class DrsConfigTest extends Specification {

    @Rule
    OutputCapture capture = new OutputCapture()

    @Unroll
    def 'should recognise the documented option drs.#option'() {
        when:
        new ConfigValidator().validate(new ConfigMap([drs: [(option): 'value']]))

        then:
        !capture.toString().contains('Unrecognized config option')

        where:
        option << ['accessToken', 'username', 'password', 'metadataScheme']
    }

    def 'should recognise the options of drs.publish'() {
        when:
        new ConfigValidator().validate(new ConfigMap([drs: [publish: [
            server: 'drs.example.org', include: ['*.bam'], fields: [description: 'x'], index: 'drs.tsv', failOnError: false]]]))

        then:
        !capture.toString().contains('Unrecognized config option')
    }

    def 'should warn about an unknown drs option'() {
        when:
        new ConfigValidator().validate(new ConfigMap([drs: [foo: 'value']]))

        then:
        capture.toString().contains("Unrecognized config option 'drs.foo'")
    }

    @Unroll
    def 'should recognise the options of drs.hosts as parsed by #parser.simpleName'() {
        when:
        def config = parser.getConstructor().newInstance().parse("""
            drs {
                hosts {
                    '${host}' {
                        accessToken = 'token'
                    }
                    'localhost:8080' {
                        username = 'me'
                        password = 'pass'
                    }
                }
            }
            """)
        new ConfigValidator().validate(config)

        then:
        config.drs.hosts == [
            (host)           : [accessToken: 'token'],
            'localhost:8080' : [username: 'me', password: 'pass'],
        ]
        !capture.toString().contains('Unrecognized config option')

        where:
        parser         | host
        ConfigParserV1 | 'drs.example.org'
        ConfigParserV2 | 'drs.example.com'  // another host, as Nextflow gives each warning only once
    }
}
