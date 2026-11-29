# Virtual Schema for PostgreSQL 4.1.1, released 2026-??-??

Code name: Stabilize timezone-aware datatype tests, fixed vulnerabilities CVE-2026-134841, CVE-2026-134842, CVE-2026-134843, CVE-2026-134844, CVE-2026-134845, CVE-2026-134846, CVE-2026-134847, CVE-2026-134848, CVE-2026-132043

## Summary

This release stabilizes integration tests for PostgreSQL timezone-aware datatypes across daylight saving time changes.

This release fixes the following 9 vulnerabilities:

### CVE-2026-134841 (CWE-89) in dependency `org.postgresql:postgresql:jar:42.7.14:compile`
pgjdbc, the PostgreSQL JDBC Driver, misreads some quoted text in its query parser. A `}` inside a literal ends a JDBC escape such as `{ts}`, and the rest of the literal is translated as SQL. A dollar quote whose tag has a non-ASCII symbol or space is not recognized. An `E''` string with a doubled quote is scanned as a standard string. `{fn right}` and `{fn timestampdiff}` with a negative argument produce a `--` comment. In each case text that the application quoted correctly can run as SQL with the privileges of the application's database role. All versions before 42.7.15 are affected, and 42.7.15 fixes the problem.
#### References
* https://guide.sonatype.com/vulnerability/CVE-2026-134841?component-type=maven&component-name=org.postgresql%2Fpostgresql&utm_source=ossindex-client&utm_medium=integration&utm_content=1.8.1
* http://web.nvd.nist.gov/view/vuln/detail?vulnId=CVE-2026-134841
* https://github.com/CVEProject/cvelistV5/blob/main/cves/2026/134xxx/CVE-2026-134841.json

### CVE-2026-134842 (CWE-89) in dependency `org.postgresql:postgresql:jar:42.7.14:compile`
pgjdbc, the PostgreSQL JDBC Driver, can quote a string parameter for the wrong value of standard_conforming_strings when preferQueryMode=simple is set. A statement, trigger or configuration reload can turn the setting off during a session. A parameter value with a backslash and a quote then ends the literal, and the rest of the value runs as SQL. Before 42.7.6 any session with the setting off was affected. The statement cache can also reuse a parse made under the other setting. With allowEncodingChanges=true and the EUC_JP or SJIS client encoding, the yen sign acts as a backslash. All versions before 42.7.15 are affected, and 42.7.15 fixes the problem.
#### References
* https://guide.sonatype.com/vulnerability/CVE-2026-134842?component-type=maven&component-name=org.postgresql%2Fpostgresql&utm_source=ossindex-client&utm_medium=integration&utm_content=1.8.1
* http://web.nvd.nist.gov/view/vuln/detail?vulnId=CVE-2026-134842
* https://github.com/CVEProject/cvelistV5/blob/main/cves/2026/134xxx/CVE-2026-134842.json
* https://osv-vulnerabilities.storage.googleapis.com/GIT/CVE-2026-134842.json

### CVE-2026-134843 (CWE-755) in dependency `org.postgresql:postgresql:jar:42.7.14:compile`
pgjdbc, the PostgreSQL JDBC Driver, does not close the connection when an unchecked exception interrupts a request. Part of a Bind message stays in the send buffer, and the server reads the bytes that follow as the rest of it. The bytes of a value uploaded later on the same connection can then run as a SQL command. Since 42.6.0 a setBinaryStream() value without a length that is executed again throws such an exception, as does the driver's own retry after SQLState 0A000 or 26000. An application stream that throws an unchecked exception has the same effect in all versions. All versions before 42.7.15 are affected, and 42.7.15 fixes the problem.
#### References
* https://guide.sonatype.com/vulnerability/CVE-2026-134843?component-type=maven&component-name=org.postgresql%2Fpostgresql&utm_source=ossindex-client&utm_medium=integration&utm_content=1.8.1
* http://web.nvd.nist.gov/view/vuln/detail?vulnId=CVE-2026-134843
* https://github.com/CVEProject/cvelistV5/blob/main/cves/2026/134xxx/CVE-2026-134843.json

### CVE-2026-134844 (CWE-427) in dependency `org.postgresql:postgresql:jar:42.7.14:compile`
pgjdbc, the PostgreSQL JDBC Driver, uses unqualified operators and functions in the catalog queries of DatabaseMetaData, ResultSetMetaData and TypeInfoCache. A role with CREATE on a schema of the application's search_path can add an operator with an exact type match, and the server runs it with the privileges of the application's role. TypeInfoCache also resolves an unqualified type name such as interval by its own ranking. A domain with that name in another schema, even the temporary schema of another session, can be used instead, and its CHECK runs in the application's session. All versions before 42.7.15 are affected, and 42.7.15 fixes the problem.
#### References
* https://guide.sonatype.com/vulnerability/CVE-2026-134844?component-type=maven&component-name=org.postgresql%2Fpostgresql&utm_source=ossindex-client&utm_medium=integration&utm_content=1.8.1
* http://web.nvd.nist.gov/view/vuln/detail?vulnId=CVE-2026-134844
* https://github.com/pgjdbc/pgjdbc/security/advisories/GHSA-j75g-99q3-vr5c
* https://github.com/CVEProject/cvelistV5/blob/main/cves/2026/134xxx/CVE-2026-134844.json

### CVE-2026-134845 (CWE-295) in dependency `org.postgresql:postgresql:jar:42.7.14:compile`
pgjdbc, the PostgreSQL JDBC Driver, does not enforce TLS for some settings that ask for it. When sslmode is not set, an ssl value such as 1, on, yes or verify-full gives sslmode=prefer, or no TLS before 42.2.5. A service given in the Properties instead of the URL is ignored, so the sslmode of its pg_service.conf entry is lost. BaseDataSource.setUrl() keeps an sslmode, channelBinding or gssEncMode that was set before it. An attacker on the network path can then read and change the traffic. Versions 9.4.1208 through 42.7.14 are affected, and 42.7.15 fixes the problem.
#### References
* https://guide.sonatype.com/vulnerability/CVE-2026-134845?component-type=maven&component-name=org.postgresql%2Fpostgresql&utm_source=ossindex-client&utm_medium=integration&utm_content=1.8.1
* http://web.nvd.nist.gov/view/vuln/detail?vulnId=CVE-2026-134845
* https://github.com/CVEProject/cvelistV5/blob/main/cves/2026/134xxx/CVE-2026-134845.json
* https://osv-vulnerabilities.storage.googleapis.com/GIT/CVE-2026-134845.json

### CVE-2026-134846 (CWE-294) in dependency `org.postgresql:postgresql:jar:42.7.14:compile`
pgjdbc, the PostgreSQL JDBC Driver, does not check the token state that GSSContext.unwrap() reports on a GSS-encrypted connection. An attacker on the network path can replay an earlier server packet from the same connection, and the driver accepts it as the answer to the current query. The driver also shares one MessageProp between reading and writing. One integrity-only packet from the server then makes the driver send later SQL and parameters without encryption. Only connections with gssEncMode=prefer or require that start GSS encryption are affected. Versions 42.2.15 through 42.7.14 are affected, and 42.7.15 fixes the problem.
#### References
* https://guide.sonatype.com/vulnerability/CVE-2026-134846?component-type=maven&component-name=org.postgresql%2Fpostgresql&utm_source=ossindex-client&utm_medium=integration&utm_content=1.8.1
* http://web.nvd.nist.gov/view/vuln/detail?vulnId=CVE-2026-134846
* https://github.com/pgjdbc/pgjdbc/security/advisories/GHSA-hcjc-54fp-2p42
* https://github.com/CVEProject/cvelistV5/blob/main/cves/2026/134xxx/CVE-2026-134846.json
* https://osv-vulnerabilities.storage.googleapis.com/GIT/CVE-2026-134846.json

### CVE-2026-134847 (CWE-197) in dependency `org.postgresql:postgresql:jar:42.7.14:compile`
pgjdbc, the PostgreSQL JDBC Driver, cuts the weight and scale of a BigDecimal to 16 bits when it sends the value in binary, which is the default. The server then stores a different number without an error. For example 999999.99e-262144 is stored as 999999.99, so a tiny value can pass a range check and be stored as a large one. The driver also computes 10 to the power of the scale first, so a short value such as 1e-200000000 keeps a thread busy for minutes. Versions 42.3.0 through 42.7.14 are affected, and 42.7.15 fixes the problem.
#### References
* https://guide.sonatype.com/vulnerability/CVE-2026-134847?component-type=maven&component-name=org.postgresql%2Fpostgresql&utm_source=ossindex-client&utm_medium=integration&utm_content=1.8.1
* http://web.nvd.nist.gov/view/vuln/detail?vulnId=CVE-2026-134847
* https://github.com/CVEProject/cvelistV5/blob/main/cves/2026/134xxx/CVE-2026-134847.json
* https://osv-vulnerabilities.storage.googleapis.com/GIT/CVE-2026-134847.json

### CVE-2026-134848 (CWE-158) in dependency `org.postgresql:postgresql:jar:42.7.14:compile`
pgjdbc, the PostgreSQL JDBC Driver, does not refuse a NUL character in a startup parameter. The StartupMessage is a list of NUL-terminated strings, so a NUL in the database name, user, currentSchema, options or ApplicationName adds further parameters. %00 in a URL decodes to a NUL. Someone who controls part of the URL or a property can choose another login role or add replication=database, although the connection still has to pass the authentication of that role. On a server that trusts the client, the attacker can log in as any role. All versions before 42.7.15 are affected, and 42.7.15 fixes the problem.
#### References
* https://guide.sonatype.com/vulnerability/CVE-2026-134848?component-type=maven&component-name=org.postgresql%2Fpostgresql&utm_source=ossindex-client&utm_medium=integration&utm_content=1.8.1
* http://web.nvd.nist.gov/view/vuln/detail?vulnId=CVE-2026-134848
* https://github.com/pgjdbc/pgjdbc/security/advisories/GHSA-36wf-f6m2-v42m
* https://github.com/CVEProject/cvelistV5/blob/main/cves/2026/134xxx/CVE-2026-134848.json

### CVE-2026-132043 (CWE-362) in dependency `org.eclipse:yasson:jar:3.0.4:test`
In Eclipse Yasson versions 3.0 to 3.0.5, a race condition (CWE-362) exists in the handling of @JsonbNumberFormat. Yasson creates one java.text.NumberFormat instance per annotated property and shares it across all threads that use the same Jsonb instance. NumberFormat is not thread-safe, and the deserializer called parse() on it without synchronization. When multiple threads deserialize concurrently, a thread can receive a numeric value that belongs to another thread's input, receive an incorrect value, or fail with an exception. A remote attacker who can send concurrent requests to an application that deserializes untrusted JSON this way may cause incorrect data to be processed or cause another user's value to be returned. Exploitation requires that the application use @JsonbNumberFormat with a shared Jsonb instance and that the attacker win a timing race. This issue is fixed in version 3.0.6 by synchronizing access to the shared NumberFormat instances.
#### References
* https://guide.sonatype.com/vulnerability/CVE-2026-132043?component-type=maven&component-name=org.eclipse%2Fyasson&utm_source=ossindex-client&utm_medium=integration&utm_content=1.8.1
* http://web.nvd.nist.gov/view/vuln/detail?vulnId=CVE-2026-132043
* https://gitlab.eclipse.org/security/vulnerability-reports/-/work_items/1356

## Security

* #122: Fixed vulnerability CVE-2026-134841 in dependency `org.postgresql:postgresql:jar:42.7.14:compile`
* #123: Fixed vulnerability CVE-2026-134842 in dependency `org.postgresql:postgresql:jar:42.7.14:compile`
* #124: Fixed vulnerability CVE-2026-134843 in dependency `org.postgresql:postgresql:jar:42.7.14:compile`
* #125: Fixed vulnerability CVE-2026-134844 in dependency `org.postgresql:postgresql:jar:42.7.14:compile`
* #126: Fixed vulnerability CVE-2026-134845 in dependency `org.postgresql:postgresql:jar:42.7.14:compile`
* #127: Fixed vulnerability CVE-2026-134846 in dependency `org.postgresql:postgresql:jar:42.7.14:compile`
* #128: Fixed vulnerability CVE-2026-134847 in dependency `org.postgresql:postgresql:jar:42.7.14:compile`
* #129: Fixed vulnerability CVE-2026-134848 in dependency `org.postgresql:postgresql:jar:42.7.14:compile`
* #130: Fixed vulnerability CVE-2026-132043 in dependency `org.eclipse:yasson:jar:3.0.4:test`

## Bugfixes

* #92: Stabilized integration tests for PostgreSQL `TIME WITH TIME ZONE` and `TIMESTAMP WITH TIME ZONE` values.

## Dependency Updates

### Compile Dependency Updates

* Updated `com.exasol:virtual-schema-common-jdbc:14.1.0` to `14.1.1`
* Updated `org.postgresql:postgresql:42.7.14` to `42.7.15`

### Test Dependency Updates

* Updated `com.exasol:test-db-builder-java:4.0.3` to `5.0.0`
* Updated `com.exasol:virtual-schema-common-jdbc:14.1.0` to `14.1.1`
* Updated `org.junit.jupiter:junit-jupiter:5.14.4` to `6.1.3`
* Updated `org.mockito:mockito-junit-jupiter:5.24.0` to `5.25.0`

### Plugin Dependency Updates

* Updated `com.exasol:project-keeper-maven-plugin:5.7.7` to `5.8.2`
