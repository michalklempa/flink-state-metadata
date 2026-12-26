# Flink State Metadata Manipulation
## Download
Download [state-metadata-1.1.1.jar from Maven Central](https://search.maven.org/search?q=a:state-metadata). 

## Usage
```
usage: java -jar state-metadata-1.1.1.jar --input.file old_metadata --output.file _metadata \
  --input.uri s3://old-bucket/old-savepoints/savepoint-b9888f-a23df1784fa3 \
  --output.uri s3://new-bucket/new-savepoints/savepoint-b9888f-a23df1784fa3
```

## Requirements
Java 8+, and Maven to build.

Pick the release by the Flink version that will start from the relocated savepoint:

- Flink 1.11 or newer: 1.1.1. It bundles Flink 1.11 and writes metadata format version 3, which older Flink cannot read.
- Flink 1.9 or 1.10: 1.0.0. It bundles Flink 1.9 and writes metadata format version 2.

The tool is for savepoints created by Flink 1.10 or older, which contain absolute URIs. Savepoints created by Flink 1.11 or newer use relative paths and can in most cases be moved as a whole directory without it. The tool fails on them with `Cannot deserialize a RelativeFileStateHandle`.

## Build
```
mvn clean package
```

## Publishing to Maven Central

Publishing goes through the Central Publisher Portal. Follow the official guide:
<https://central.sonatype.org/publish/publish-portal-maven/#usage>

### Prerequisites

1. A verified namespace (`com.michalklempa.flink` is under `com.michalklempa`) at <https://central.sonatype.com>.

1. A portal token, generated as described in
   <https://central.sonatype.org/publish/generate-portal-token/>, put into
   `~/.m2/settings.xml`:

   ```xml
   <settings>
     <servers>
       <server>
         <id>central</id>
         <username><!-- token username --></username>
         <password><!-- token password --></password>
       </server>
     </servers>
   </settings>
   ```

   The `<id>` must be `central`, it matches `publishingServerId` in the `release` profile.

1. A GPG key whose public part is published to a keyserver:

   ```bash
   gpg --keyserver keyserver.ubuntu.com --send-keys <KEYID>
   ```

### Deploy

Check that the version in `pom.xml` is the one to release (a version already on Central cannot be replaced), then:

```bash
mvn clean deploy -Prelease -s ~/.m2/settings.xml
```

`-s ~/.m2/settings.xml` selects the user settings file with the portal token explicitly,
regardless of what the global (sdkman) `conf/settings.xml` contains.

The `release` profile attaches the sources and javadoc jars, signs everything and uploads the bundle
to the portal. `autoPublish` is `true`, so the release is published as soon as the portal validates it
and cannot be taken back. To inspect the bundle first, set `<autoPublish>false</autoPublish>` in the
`release` profile and publish it manually from <https://central.sonatype.com/publishing/deployments>.

To check the build without signing or uploading: `mvn clean verify -Prelease -Dgpg.skip`.

### Selecting the signing key

Signing is fully interactive, no passphrase is stored anywhere. The key is chosen
per invocation:

```bash
mvn clean deploy -Prelease -s ~/.m2/settings.xml -Dgpg.keyname=<KEYID>
```

`gpg.keyname` accepts a key id, fingerprint or uid (e-mail). List available keys with:

```bash
gpg --list-secret-keys --keyid-format=long
```

If `-Dgpg.keyname` is omitted, gpg uses its default key (the first secret key, or
`default-key` from `~/.gnupg/gpg.conf`). During the build a pinentry dialog prompts for
the key passphrase. Do not run with `-B`/`--batch-mode`, it suppresses the prompt.
gpg-agent caches the passphrase (~10 minutes); force a re-prompt with
`gpgconf --kill gpg-agent`.

This repository is part of the example how-to guide: [https://michalklempa.com/2020/03/move-flink-savepoint-to-different-s3-bucket/](https://michalklempa.com/2020/03/move-flink-savepoint-to-different-s3-bucket/)
