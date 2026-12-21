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

package nextflow.ga4gh.tes.client.api

import com.sun.net.httpserver.HttpServer
import nextflow.ga4gh.tes.client.ApiClient
import nextflow.ga4gh.tes.client.JSON
import nextflow.ga4gh.tes.client.model.TesServiceInfo
import nextflow.ga4gh.tes.client.model.TesServiceType
import spock.lang.Specification

class TaskServiceApiTest extends Specification {

    // Funnel 0.11's answer to GET /service-info
    static final String FUNNEL_SERVICE_INFO = '''
        {
          "contactUrl": "https://ohsu-comp-bio.github.io/funnel/",
          "createdAt": "2016-03-21T16:27:49-07:00",
          "description": "Funnel is a toolkit for distributed task execution via a simple, standard API.",
          "documentationUrl": "https://ohsu-comp-bio.github.io/funnel/",
          "environment": "development",
          "id": "org.ga4gh.funnel",
          "name": "",
          "organization": { "name": "OHSU Computational Biology", "url": "https://github.com/ohsu-comp-bio" },
          "storage": [ "file:///path/to/local/funnel-storage", "s3://ohsu-compbio-funnel/storage" ],
          "tesResources_backend_parameters": [ "" ],
          "type": { "artifact": "tes", "group": "org.ga4gh", "version": "unknown" },
          "updatedAt": "2026-12-21T05:05:54Z",
          "version": "unknown"
        }
        '''

    def 'should get the service info from a TES server'() {
        given:
        def server = HttpServer.create(new InetSocketAddress('127.0.0.1', 0), 0)
        server.createContext('/service-info') { exchange ->
            def body = FUNNEL_SERVICE_INFO.bytes
            exchange.responseHeaders.add('Content-Type', 'application/json')
            exchange.sendResponseHeaders(200, body.length)
            exchange.responseBody.withStream { it.write(body) }
        }
        server.start()
        def api = new TaskServiceApi(new ApiClient().setBasePath("http://127.0.0.1:${server.address.port}"))

        when:
        def info = api.getServiceInfo()

        then:
        info.id == 'org.ga4gh.funnel'
        info.organization.name == 'OHSU Computational Biology'
        info.storage == ['file:///path/to/local/funnel-storage', 's3://ohsu-compbio-funnel/storage']
        info.createdAt.year == 2016
        and:
        info.type.group == 'org.ga4gh'
        info.type.artifact == 'tes'
        info.type.version == 'unknown'
        and:
        info.tesServiceInfoType.group == 'org.ga4gh'
        info.tesServiceInfoType.tesServiceTypeArtifact == TesServiceType.ArtifactEnum.TES

        cleanup:
        server?.stop(0)
    }

    def 'should write the service type once'() {
        given:
        def json = new JSON()
        def type = new TesServiceType().tesServiceTypeArtifact(TesServiceType.ArtifactEnum.TES)
        type.group('org.ga4gh').version('1.1.0')
        def info = new TesServiceInfo().tesServiceInfoType(type)
        info.id('example').name('Example')

        when:
        def map = json.deserialize(json.serialize(info), Map)
        def back = json.deserialize(json.serialize(info), TesServiceInfo)

        then:
        map.type == [group: 'org.ga4gh', artifact: 'tes', version: '1.1.0']
        back.tesServiceInfoType.tesServiceTypeArtifact == TesServiceType.ArtifactEnum.TES
        back.type.artifact == 'tes'
        back == info
    }
}
