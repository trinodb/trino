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

# Single node Trino with the Zendesk catalog. Needs .env and the driver in drivers/.
.PHONY: start stop logs image dev

REPO := $(abspath ../..)
WEBAPP := $(REPO)/core/trino-web-ui/src/main/resources/webapp
VERSION := $(shell sed -n 's:.*<version>\(.*-SNAPSHOT\)</version>.*:\1:p' $(REPO)/pom.xml | head -1)
# The image that image layers the jars on, and the image it produces
BASE_IMAGE ?= trino-with-cdata:local
WORKBENCH_IMAGE ?= trino-with-cdata:workbench

# Builds the image, starts Trino and waits until the zendesk catalog is loaded.
# TRINO_IMAGE from the environment or Make overrides .env; otherwise Compose uses .env.
start:
	docker compose up --build --detach --wait
	@echo "Trino is up: http://localhost:8080/ui  (SQL workbench: http://localhost:8080/ui/workbench)"

stop:
	docker compose down

logs:
	docker compose logs --follow trino

# Rebuilds the Web UI (with the SQL workbench) and the server jar from this checkout, and layers them
# on BASE_IMAGE. This is a shortcut for local work that is only valid while BASE_IMAGE was built from
# the same Trino version: the full build is ./mvnw install followed by core/docker/build.sh.
# Needs bun for the Web UI build; Maven runs in a JDK container, so no local JDK is needed.
image:
	cd "$(WEBAPP)" && bun install --frozen-lockfile && bun run build
	docker run --rm -v "$(REPO)":/w -v trino-cdata-m2:/root/.m2 -w /w eclipse-temurin:25-jdk bash -c \
		'apt-get update -qq >/dev/null && apt-get install -y -qq git >/dev/null && git config --global --add safe.directory /w && \
		rm -rf core/trino-web-ui/target/classes/webapp && \
		./mvnw -nsu -B -q -pl core/trino-web-ui,core/trino-main package -DskipTests -Dair.check.skip-all=true -Dskip.bun -Dskip.installbun'
	rm -rf .workbench && mkdir .workbench
	cp "$(REPO)/core/trino-main/target/trino-main-$(VERSION).jar" "$(REPO)/core/trino-web-ui/target/trino-web-ui-$(VERSION).jar" .workbench/
	printf 'FROM %s\nCOPY --chown=trino:trino trino-main-$(VERSION).jar /usr/lib/trino/lib/io.trino_trino-main-$(VERSION).jar\nCOPY --chown=trino:trino trino-web-ui-$(VERSION).jar /usr/lib/trino/lib/io.trino_trino-web-ui-$(VERSION).jar\n' "$(BASE_IMAGE)" \
		| docker build -t "$(WORKBENCH_IMAGE)" -f - .workbench
	rm -rf .workbench

# Builds the image with the current Web UI and starts Trino on it
dev: image
	TRINO_IMAGE="$(WORKBENCH_IMAGE)" $(MAKE) start
