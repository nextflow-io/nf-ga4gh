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

    def 'should warn about an unknown drs option'() {
        when:
        new ConfigValidator().validate(new ConfigMap([drs: [foo: 'value']]))

        then:
        capture.toString().contains("Unrecognized config option 'drs.foo'")
    }
}
