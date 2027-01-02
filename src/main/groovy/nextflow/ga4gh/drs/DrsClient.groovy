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

import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import groovy.transform.CompileStatic
import groovy.util.logging.Slf4j

/**
 * Minimal HTTP client for the GA4GH Data Repository Service (DRS) API.
 *
 * Resolves a {@code drs://host/object_id} URI to a concrete download URL
 * via the two-hop DRS protocol:
 * <ol>
 *   <li>{@code GET https://host/ga4gh/drs/v1/objects/{object_id}} —
 *       returns a DrsObject with an {@code access_methods} array.</li>
 *   <li>If the chosen access method has only an {@code access_id} (no
 *       inline {@code access_url}):
 *       {@code GET https://host/ga4gh/drs/v1/objects/{object_id}/access/{access_id}}
 *       — returns an {@code AccessURL} with the final URL and optional
 *       auth headers.</li>
 * </ol>
 *
 * Access method preference order: {@code https} > {@code s3} > {@code gs}
 * > {@code ftp} > any other type.
 *
 * @author nf-ga4gh contributors
 */
@Slf4j
@CompileStatic
class DrsClient {

    /** Ordered preference for access method types */
    static final List<String> ACCESS_TYPE_PREFERENCE = ['https', 's3', 'gs', 'ftp']

    private final String bearerToken

    /**
     * Optional HTTP Basic auth credentials ({@code username:password}, already
     * base64-encoded) sent as {@code Authorization: Basic <credentials>} when
     * no bearer token is configured. Used by DRS servers (e.g. Syfon in
     * {@code auth.mode: local} / {@code basic} mode) that gate the metadata
     * API with Basic auth rather than a bearer token.
     */
    private final String basicAuthCredentials

    /**
     * The URL scheme used to contact the DRS metadata API.
     * Production deployments always use {@code https}; set to {@code http}
     * in tests that stub with plain-HTTP servers (e.g. WireMock).
     */
    private final String metadataScheme

    /** GA4GH Passports, which DRS takes in the body of a {@code POST} instead of a header */
    private final List<String> passports

    DrsClient(String bearerToken = null, String metadataScheme = 'https', String username = null, String password = null, List<String> passports = null) {
        this.passports = passports
        this.bearerToken = bearerToken
        this.metadataScheme = metadataScheme
        this.basicAuthCredentials = (username && password)
            ? Base64.encoder.encodeToString("${username}:${password}".getBytes('UTF-8'))
            : null
    }

    /**
     * Resolve a {@code drs://} URI to an {@link AccessUrl} containing the
     * concrete download URL and any required HTTP headers.
     *
     * @param drsUri  a URI with scheme {@code drs}, e.g. {@code drs://drs.example.org/314159}
     * @return        the resolved {@link AccessUrl}
     * @throws IllegalArgumentException if {@code drsUri} is not a {@code drs://} URI
     * @throws IOException              if the DRS server returns an error or no usable access method is found
     */
    AccessUrl resolve(URI drsUri) throws IOException {
        if (drsUri.scheme != 'drs')
            throw new IllegalArgumentException("Expected a drs:// URI, got: $drsUri")

        final host = drsUri.host
        final port = drsUri.port > 0 ? ":${drsUri.port}" : ''
        // DRS object IDs may contain path segments; strip the leading '/'
        final objectId = drsUri.path?.replaceFirst('^/', '') ?: ''

        final baseUrl = "${metadataScheme}://${host}${port}/ga4gh/drs/v1"

        log.debug "[DRS] Resolving object: $drsUri"

        // --- Hop 1: GET /objects/{object_id} ---
        final objectUrl = "${baseUrl}/objects/${objectId}"
        final drsObject = readJson(objectUrl)
        return resolveAccess(baseUrl, objectId, host, drsObject)
    }

    /**
     * Fetch the DRS object metadata (hop 1 only) and return its size and
     * timestamps. Used to answer {@code readAttributes} so the file can be
     * staged into a task work directory without downloading it first.
     *
     * @param drsUri a {@code drs://} URI
     * @return a {@link DrsStat} with size (bytes) and modified time (epoch millis)
     */
    DrsStat stat(URI drsUri) throws IOException {
        if (drsUri.scheme != 'drs')
            throw new IllegalArgumentException("Expected a drs:// URI, got: $drsUri")

        final host = drsUri.host
        final port = drsUri.port > 0 ? ":${drsUri.port}" : ''
        final objectId = drsUri.path?.replaceFirst('^/', '') ?: ''
        final baseUrl = "${metadataScheme}://${host}${port}/ga4gh/drs/v1"

        final drsObject = readJson("${baseUrl}/objects/${objectId}")
        final size = (drsObject.size as Number)?.longValue() ?: 0L
        final modified = parseTimestamp(drsObject.updated_time as String) ?:
                         parseTimestamp(drsObject.created_time as String) ?: 0L
        return new DrsStat(size: size, modifiedMillis: modified)
    }

    private static Long parseTimestamp(String iso) {
        if (!iso) return null
        try {
            return java.time.Instant.parse(iso).toEpochMilli()
        }
        catch (Exception ignored) {
            return null
        }
    }

    private AccessUrl resolveAccess(String baseUrl, String objectId, String host, Map drsObject) throws IOException {

        final accessMethods = drsObject.access_methods as List<Map>
        if (!accessMethods)
            throw new IOException("DRS object '${objectId}' at '${host}' has no access_methods")

        final chosen = chooseAccessMethod(accessMethods)
        log.debug "[DRS] Chose access method: type=${chosen.type}"

        // --- Hop 2 (optional): GET /objects/{object_id}/access/{access_id} ---
        // When an access_id is present it always means a second-hop presigned URL is
        // required — even if access_url is also set (some servers set access_url to an
        // s3:// object key rather than an HTTP URL).  Prefer the access_id path so we
        // always end up with an HTTP(S) URL we can open.
        final accessId = chosen.access_id as String
        if (!accessId) {
            // No access_id → the inline access_url must be an HTTP(S) URL we can open directly
            final inlineUrl = chosen.access_url as Map
            if (!inlineUrl?.url)
                throw new IOException("DRS access method for object '${objectId}' has neither access_url nor access_id")
            final headers = (inlineUrl.headers as Map<String, String>) ?: Collections.<String, String>emptyMap()
            return new AccessUrl(url: inlineUrl.url as String, headers: headers)
        }

        final accessUrl = "${baseUrl}/objects/${objectId}/access/${accessId}"
        log.debug "[DRS] Fetching access URL via access_id: $accessId"
        final accessResponse = readJson(accessUrl)

        final url = accessResponse.url as String
        if (!url)
            throw new IOException("DRS access endpoint returned no URL for object '${objectId}', access_id '${accessId}'")

        final headers = (accessResponse.headers as Map<String, String>) ?: Collections.<String, String>emptyMap()
        return new AccessUrl(url: url, headers: headers)
    }

    /**
     * Pick the best access method from the list according to
     * {@link #ACCESS_TYPE_PREFERENCE}.  Falls back to the first entry if
     * none of the preferred types are present.
     */
    protected Map chooseAccessMethod(List<Map> accessMethods) {
        for (String preferred : ACCESS_TYPE_PREFERENCE) {
            final match = accessMethods.find { (it.type as String) == preferred }
            if (match)
                return match
        }
        // Fall back to whatever is first
        return accessMethods[0]
    }

    /**
     * Register an object, which the server gives an ID. Its bytes have to be at the
     * URL of its access method already.
     *
     * {@code POST /objects/register} is in the draft of DRS 1.6, and optional there.
     *
     * @param server    a {@code drs://} URI with the server's host and port
     * @param candidate the object, as a {@code DrsObjectCandidate} of the DRS API
     * @return the ID of the new object
     */
    String register(URI server, Map candidate) throws IOException {
        final url = "${metadataScheme}://${server.authority}/ga4gh/drs/v1/objects/register"
        final response = sendJson('POST', url, [candidates: [candidate]])
        final id = (response.objects as List<Map>)?.find()?.id as String
        if (!id)
            throw new IOException("DRS request to '${url}' returned no object ID")
        return id
    }

    /**
     * Read an object or access URL: with a {@code POST} of the Passports, if there are
     * any, or else with a {@code GET}. That is also for a server without the {@code POST},
     * which can still have objects that are open to everyone.
     */
    private Map readJson(String url) throws IOException {
        if (!passports)
            return getJson(url)
        try {
            return sendJson('POST', url, [passports: passports])
        }
        catch (HttpException e) {
            if (e.status == 405 || e.status == 501) {
                log.debug "[DRS] $url takes no Passports (HTTP ${e.status}): reading it without"
                return getJson(url)
            }
            final expired = passports.count { isExpired(it) }
            if (expired && e.status in [400, 401, 403])
                throw new IOException("${e.message} -- ${expired == passports.size() ? 'the' : expired} GA4GH Passport${expired > 1 ? 's' : ''} for this host ${expired > 1 ? 'have' : 'has'} expired", e)
            throw e
        }
    }

    /**
     * Whether the expiry time of a Passport, a JSON Web Token, is over. It is only for
     * an error message: the DRS server is what checks a Passport.
     */
    protected static boolean isExpired(String passport) {
        try {
            final claims = new JsonSlurper().parse(Base64.urlDecoder.decode(passport.tokenize('.')[1])) as Map
            final exp = claims.exp as Number
            return exp != null && exp.longValue() * 1000 < System.currentTimeMillis()
        }
        catch (Exception ignored) {
            return false
        }
    }

    /**
     * HTTP GET a JSON endpoint and return the parsed response as a Map.
     */
    protected Map getJson(String url) throws IOException {
        return sendJson('GET', url)
    }

    /**
     * Send a request, with an optional JSON body, and return the parsed response as a Map.
     */
    protected Map sendJson(String method, String url, Map body = null) throws IOException {
        log.trace "[DRS] $method $url"
        final connection = new URL(url).openConnection() as HttpURLConnection
        try {
            connection.requestMethod = method
            connection.setRequestProperty('Accept', 'application/json')
            if (bearerToken)
                connection.setRequestProperty('Authorization', "Bearer ${bearerToken}")
            else if (basicAuthCredentials)
                connection.setRequestProperty('Authorization', "Basic ${basicAuthCredentials}")

            if (body != null) {
                connection.doOutput = true
                connection.setRequestProperty('Content-Type', 'application/json')
                connection.outputStream.withCloseable { it.write(JsonOutput.toJson(body).getBytes('UTF-8')) }
            }

            final status = connection.responseCode
            if (status < 200 || status >= 300) {
                final error = connection.errorStream?.text ?: '(no body)'
                throw new HttpException(status, "DRS request to '${url}' failed with HTTP ${status}: ${error}")
            }

            return new JsonSlurper().parse(connection.inputStream) as Map
        }
        finally {
            connection.disconnect()
        }
    }

    /** A DRS server's answer to a request that failed */
    static class HttpException extends IOException {
        final int status

        HttpException(int status, String message) {
            super(message)
            this.status = status
        }
    }

    // -------------------------------------------------------------------------
    // Value type returned by resolve()
    // -------------------------------------------------------------------------

    /**
     * The concrete download URL and any HTTP headers required to access it,
     * as returned by the DRS server.
     */
    static class AccessUrl {
        /** The resolved HTTPS (or other scheme) download URL */
        String url
        /**
         * Optional HTTP headers that must be forwarded when downloading,
         * e.g. {@code Authorization: Bearer <token>} for presigned URLs
         * that also require an auth header.
         */
        Map<String, String> headers = Collections.emptyMap()

        @Override
        String toString() { "AccessUrl(url=$url, headers=$headers)" }
    }

    /**
     * Lightweight object metadata from DRS hop 1, used to answer
     * {@code readAttributes} without downloading the object.
     */
    static class DrsStat {
        /** Object size in bytes */
        long size
        /** Last-modified time in epoch milliseconds (0 if unknown) */
        long modifiedMillis

        @Override
        String toString() { "DrsStat(size=$size, modifiedMillis=$modifiedMillis)" }
    }
}
