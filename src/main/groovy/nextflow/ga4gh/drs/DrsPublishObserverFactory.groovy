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

import groovy.transform.CompileStatic
import nextflow.Session
import nextflow.ga4gh.drs.config.DrsPublishConfig
import nextflow.trace.TraceObserverFactoryV2
import nextflow.trace.TraceObserverV2
import org.pf4j.Extension

/**
 * Registers published files with a DRS server when {@code drs.publish.server} is set.
 *
 * @author nf-ga4gh contributors
 */
@Extension
@CompileStatic
class DrsPublishObserverFactory implements TraceObserverFactoryV2 {

    @Override
    Collection<TraceObserverV2> create(Session session) {
        final drs = session.config?.get('drs')
        final publish = drs instanceof Map ? ((Map) drs).get('publish') : null
        final config = publish instanceof Map ? new DrsPublishConfig((Map) publish) : null
        return config?.server ? [(TraceObserverV2) new DrsPublishObserver(session, config)] : Collections.<TraceObserverV2> emptyList()
    }
}
