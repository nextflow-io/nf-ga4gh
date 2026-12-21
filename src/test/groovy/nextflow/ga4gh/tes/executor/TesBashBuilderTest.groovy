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

package nextflow.ga4gh.tes.executor

import java.nio.file.Files

import nextflow.processor.TaskBean
import spock.lang.Specification

/**
 *
 * @author Paolo Di Tommaso <paolo.ditommaso@gmail.com>
 */
class TesBashBuilderTest extends Specification {


    def 'test bash wrapper' () {

        given:
        def folder = Files.createTempDirectory('test')

        /*
         * simple bash run
         */
        when:
        def bash = new TesBashBuilder([
                name: 'Hello 1',
                workDir: folder,
                script: 'echo Hello world!',
        ] as TaskBean, null)
        bash.build()

        then:
        Files.exists(folder.resolve('.command.sh'))
        Files.exists(folder.resolve('.command.run'))

        folder.resolve('.command.sh').text ==
                '''
                #!/bin/bash -ue
                echo Hello world!
                '''
                        .stripIndent().leftTrim()


        folder.resolve('.command.run').text.contains('nxf_main')

        cleanup:
        folder?.deleteDir()
    }

    def 'should run the header script before the before script' () {

        given:
        def folder = Files.createTempDirectory('test')
        def bash = new TesBashBuilder([
                name: 'Hello 1',
                workDir: folder,
                script: 'echo Hello world!',
                beforeScript: 'echo before-script',
        ] as TaskBean, null)
        bash.headerScript = 'touch /work/.command.trace'

        when:
        bash.build()
        def wrapper = folder.resolve('.command.run').text

        then:
        // the header runs at the top of the wrapper, so the files it creates
        // exist even when the before script fails under `set -e`
        wrapper.indexOf('touch /work/.command.trace') >= 0
        wrapper.indexOf('touch /work/.command.trace') < wrapper.indexOf('set -e')
        wrapper.indexOf('touch /work/.command.trace') < wrapper.indexOf('echo before-script')

        cleanup:
        folder?.deleteDir()
    }


}
