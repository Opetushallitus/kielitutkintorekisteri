FROM maven:3.10.2-amazoncorretto-25-al2023 AS backend-builder

WORKDIR /kitu

COPY server /kitu/server

WORKDIR /kitu/server

RUN mvn package -DskipTests

FROM amazoncorretto:25.0.5-al2023-headless

# AL2023 lukitsee releaseverin pohjaimagen versioon, joten ilman
# --releasever=latest -valitsinta dnf upgrade ei päivitä mitään.
# OS_PATCH_DATE vaihtuu päivittäin (build.yml) ja rikkoo kerrosvälimuistin,
# jotta tietoturvakorjaukset päätyvät imageen ilman uutta pohjaimagen tagia.
ARG OS_PATCH_DATE=unset
RUN echo "OS-päivitykset: ${OS_PATCH_DATE}" \
 && dnf -y upgrade --releasever=latest \
 && dnf clean all \
 && rm -rf /var/cache/dnf

# amazoncorretto:*-al2023 on minimaalinen AL2023 -image ilman
# shadow-utils-pakettia, joten lisätään ei-root-käyttäjä suoraan
# /etc/passwd- ja /etc/group-tiedostoihin pakettien asentamisen sijaan.
RUN echo 'app:x:10001:' >> /etc/group \
 && echo 'app:x:10001:10001::/kitu:/sbin/nologin' >> /etc/passwd \
 && mkdir -p /kitu/server/target \
 && chown -R 10001:10001 /kitu

WORKDIR /kitu/server/target

COPY --from=backend-builder --chown=10001:10001 /kitu/server/target/kitu-0.0.1-SNAPSHOT.jar /kitu/server/target/kitu-0.0.1-SNAPSHOT.jar

USER 10001

# G1 palauttaa keon käyttöjärjestelmälle vain roskienkeruun yhteydessä, ja
# hiljaisella palvelulla keruiden väli on kymmeniä minuutteja. Jaksollinen
# keruu käynnistyy, kun edellisestä keruusta on kulunut 5 minuuttia.
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-XX:G1PeriodicGCInterval=300000", "-jar", "kitu-0.0.1-SNAPSHOT.jar"]
