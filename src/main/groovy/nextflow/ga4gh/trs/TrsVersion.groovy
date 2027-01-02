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

package nextflow.ga4gh.trs

import groovy.transform.Canonical
import groovy.transform.CompileStatic

/**
 * A version of a workflow in a GA4GH Tool Registry Service (TRS).
 *
 * @author nf-ga4gh contributors
 */
@Canonical
@CompileStatic
class TrsVersion {

    /** Where a registry has its API, if that isn't where {@code trs://} URIs say it is */
    private static final Map<String, String> ROOTS = ['dockstore.org': 'https://dockstore.org/api/ga4gh/trs/v2']

    /** The URL of the registry's API, e.g. {@code https://workflowhub.eu/ga4gh/trs/v2} */
    String root
    String id
    String name

    /**
     * @param address {@code trs://<server>/<id>/<version>}, or the version's URL in the
     *      registry's API, {@code https://<server>/.../tools/<id>/versions/<version>}.
     *      In both, a slash in the ID or version is best written as {@code %2F}
     */
    static TrsVersion parse(String address) {
        final trs = address =~ '^trs://([^/]+)/(.+)/([^/]+)$'
        if( trs.matches() ) {
            final server = trs.group(1).toLowerCase()
            return new TrsVersion(ROOTS[server] ?: "https://$server/ga4gh/trs/v2".toString(), decode(trs.group(2)), decode(trs.group(3)))
        }
        final url = address =~ '^(https?://.+)/tools/(.+)/versions/([^/]+)/?$'
        if( url.matches() )
            return new TrsVersion(url.group(1), decode(url.group(2)), decode(url.group(3)))
        throw new IllegalArgumentException("Not the address of a workflow version: $address -- expected trs://<server>/<id>/<version>, or its URL in the registry's API: https://<server>/.../tools/<id>/versions/<version>")
    }

    /** The version's Nextflow files, in the registry's API */
    String getFilesUrl() {
        return "$root/tools/${encode(id)}/versions/${encode(name)}/NFL/files"
    }

    /** A folder name for it: the last part of its ID */
    String getFolder() {
        return id.tokenize('/').last().replaceAll(/[^\w.-]/, '_')
    }

    /** How to run it from its Git repository, if the ID says which that is, as Dockstore's do, or {@code null} */
    String getGitCommand() {
        final matcher = id =~ '^#workflow/((?:github[.]com|gitlab[.]com|bitbucket[.]org)/[^/]+/[^/]+)(?:/.*)?$'
        return matcher.matches() ? "nextflow run https://${matcher.group(1)} -r $name" : null
    }

    private static String decode(String text) {
        return URLDecoder.decode(text.replace('+', '%2B'), 'UTF-8')
    }

    private static String encode(String text) {
        return URLEncoder.encode(text, 'UTF-8').replace('+', '%20')
    }
}
