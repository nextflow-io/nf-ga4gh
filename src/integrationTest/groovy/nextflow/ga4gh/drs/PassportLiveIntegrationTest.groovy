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


package nextflow.ga4gh.drs

import java.nio.file.Files

import groovy.json.JsonOutput
import spock.lang.IgnoreIf
import spock.lang.Shared
import spock.lang.Specification

/**
 * Reads controlled-access objects from the DRS server of the GA4GH Starter Kit,
 * with Passports that the Starter Kit's Passport broker issues (see
 * {@code .github/workflows/drs.yml}). Both come with the same sample data: the
 * server has an object that takes a visa, and the broker has users with and without it.
 *
 * Skipped unless {@code PASSPORT_BROKER_URL} (the broker's admin API) is set.
 */
@IgnoreIf({ !System.getenv('PASSPORT_BROKER_URL') })
class PassportLiveIntegrationTest extends Specification {

    static final String OBJECT = 'e26f8428-1a5d-4465-b389-10998ba7b894'
    static final String SHA256 = 'ec44e2ad7ec84c7c42ba57b205e67c7c7416ae1932029d8364cc053cef7abe58'
    static final String VISA = '670cc2e7-9a9c-4273-9334-beb40d364e5c'
    static final String USER = '85ff5a54-48b9-4294-a91d-2be50bd2a77d'

    @Shared String drsHost = System.getenv('PASSPORT_DRS_HOST')

    /** A new Passport from the broker, with the given visas */
    private static String issue(List<String> visas) {
        final connection = new URL("${System.getenv('PASSPORT_BROKER_URL')}/admin/ga4gh/passport/v1/mint").openConnection() as HttpURLConnection
        connection.requestMethod = 'POST'
        connection.doOutput = true
        connection.setRequestProperty('Content-Type', 'application/json')
        connection.outputStream.withCloseable {
            it.write(JsonOutput.toJson([researcherId: USER, researcherEmail: 'researcher@example.org', requestedVisas: visas]).bytes)
        }
        return connection.inputStream.text.trim()
    }

    private DrsPath path(List<String> passports) {
        final provider = new DrsFileSystemProvider() {
            @Override
            protected DrsClient newDrsClient(URI drsUri) {
                new DrsClient(null, 'http', null, null, passports)
            }
        }
        return new DrsPath(new DrsFileSystem(provider, new URI("drs://$drsHost")), "/$OBJECT")
    }

    def 'should read a controlled-access object with a Passport that has its visa'() {
        when:
        final bytes = Files.readAllBytes(path([issue([VISA])]))

        then:
        bytes.digest('SHA-256') == SHA256
    }

    def 'should be refused with #CASE'() {
        given:
        final passports = [
            'no Passport': { null },
            'a Passport without the visa': { [issue([])] },
            'a Passport that was changed': { [issue([VISA]).replaceFirst(/.{6}$/, 'AAAAAA')] },
        ][CASE].call() as List<String>

        when:
        Files.readAllBytes(path(passports))

        then:
        def e = thrown(IOException)
        e.message.contains("HTTP $STATUS")
        !e.message.contains('expired')

        where:
        CASE                          | STATUS
        'no Passport'                 | 401
        'a Passport without the visa' | 403
        'a Passport that was changed' | 401
    }
}
