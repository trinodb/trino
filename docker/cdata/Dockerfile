#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# Adds the licensed CData JDBC driver to a Trino image that already contains the cdata plugin.
# The base image must be built from the same Trino version as the plugin, see core/docker/build.sh.
# If the server image was built with --keep-plugins and cdata was omitted, use an image that
# still has plugin/cdata (for example trino-with-cdata:local).
# The resulting image contains proprietary CData files. Do not push it to a public registry.
ARG TRINO_IMAGE
FROM ${TRINO_IMAGE}

# Driver JAR only (not drivers/README.md). A .lic file, when used, must sit next to the JAR.
# Driver JARs, license files, and libraries a driver needs next to it. All stay out of Git.
COPY --chown=trino:trino drivers/ /usr/lib/trino/plugin/cdata/
COPY --chown=trino:trino catalog/ /etc/trino/catalog/

# A Databricks, Salesforce or Snowflake catalog needs its plugin, which only images built by `make image` have.
# Without the plugin the catalog is left out, so that the other catalogs still start.
RUN for plugin in databricks salesforce snowflake; do \
        test -d /usr/lib/trino/plugin/$plugin || { grep -l "^connector.name=$plugin" /etc/trino/catalog/*.properties | xargs -r rm -f; }; \
    done

# Writable location for OAuthSettingsLocation, where the driver stores refreshed OAuth tokens
RUN mkdir -p /data/trino/cdata

# Fail the build when the Trino plugin or the CData driver is missing
RUN ls /usr/lib/trino/plugin/cdata/trino-cdata-*.jar && ls /usr/lib/trino/plugin/cdata/cdata.jdbc.*.jar
