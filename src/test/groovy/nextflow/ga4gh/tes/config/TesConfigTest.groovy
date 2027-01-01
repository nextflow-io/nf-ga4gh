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

package nextflow.ga4gh.tes.config

import nextflow.config.ConfigMap
import nextflow.config.ConfigValidator
import org.junit.Rule
import spock.lang.Specification
import spock.lang.Unroll
import test.OutputCapture

/**
 * Unit tests for {@link TesConfig}: Nextflow warns about any {@code tes} option
 * it doesn't declare.
 */
class TesConfigTest extends Specification {

    @Rule
    OutputCapture capture = new OutputCapture()

    @Unroll
    def 'should recognise the resource option tes.#OPTION'() {
        when:
        new ConfigValidator().validate(new ConfigMap([tes: [(OPTION): VALUE]]))

        then:
        !capture.toString().contains('Unrecognized config option')

        where:
        OPTION                    | VALUE
        'preemptible'             | true
        'zones'                   | ['us-west-1']
        'backendParameters'       | [gpu_count: 1]
        'backendParametersStrict' | true
    }

    def 'should recognise the resource options of a process'() {
        given:
        def ext = [tesPreemptible: true, tesZones: ['a'], tesBackendParameters: [gpu_count: 1], tesBackendParametersStrict: true]

        when:
        new ConfigValidator().validate(new ConfigMap([process: [ext: ext, 'withName:foo': [ext: ext]]]))

        then:
        !capture.toString().contains('Unrecognized config option')
    }

    def 'should warn about an unknown tes option'() {
        when:
        new ConfigValidator().validate(new ConfigMap([tes: [foo: 'value']]))

        then:
        capture.toString().contains("Unrecognized config option 'tes.foo'")
    }
}
