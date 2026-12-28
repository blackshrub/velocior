# Encryption and access

velocior encrypts connections with TLS 1.3, or TLS 1.2 for older clients. Clients sign in with a name and a password, and access rules say what each of them may
do. All three are off until you switch them on.

## Switch on encryption

Encrypted connections have a port of their own. They need a certificate and its key, as PEM files and without a passphrase. For a test, this command makes both
for `localhost`:

```sh
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 30 -subj /CN=localhost \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1,IP:::1" -keyout key.pem -out cert.pem
```

Start velocior with `--tls`, `--cert` and `--key`. The output begins with `Ready on [::]:9092 and [::]:9093 (encrypted)`:

```sh
velocior --listen '[::]:9092' --tls '[::]:9093' --cert cert.pem --key key.pem
```

Port 9092 stays without encryption. With `--listen 127.0.0.1:9092`, only this computer can reach it, and other computers have the encrypted port only.

Clients check whether the certificate is valid for the address they use. Without `--advertise`, velocior tells them the IP address they connected to. If the
certificate contains only a name, set `--advertise` to this name, with the port of `--listen`:

```sh
velocior --listen 127.0.0.1:9092 --tls '[::]:9093' --cert cert.pem --key key.pem --advertise kafka.example.com:9092
```

Clients on the encrypted port are then told `kafka.example.com:9093`. If an authority has signed the certificate, `cert.pem` begins with the certificate of the
server, and the intermediate certificates follow.

To renew a certificate, write the new one and its key to the same files. They count within a minute, without a restart, and existing connections go on. While
the two files do not match, the old certificate stays in use. This command shows until when the current one is valid:

```sh
openssl s_client -connect localhost:9093 < /dev/null 2> /dev/null | openssl x509 -noout -enddate
```

## Switch on sign-in

Every user has a line in a file of users. `velocior user` asks for the password twice and prints this line, which does not contain the password itself:

```sh
touch users && chmod 600 users
velocior user anna >> users
velocior --listen 127.0.0.1:9092 --tls '[::]:9093' --cert cert.pem --key key.pem --users users
```

With `--users`, clients have to sign in on both ports. The line is for SCRAM-SHA-256. For clients that use SCRAM-SHA-512, add a second one:

```sh
velocior user anna --mechanism SCRAM-SHA-512 >> users
```

A change of the file counts within a minute. To change a password, replace the line, because two lines for the same name and mechanism are an error. Whoever has
signed in before stays connected, even if the line is gone. A restart ends these connections.

## Clients

Java clients and the tools of Kafka use these properties, here in a file named `client.properties`:

```properties
security.protocol=SASL_SSL
ssl.truststore.type=PEM
ssl.truststore.location=/path/to/cert.pem
sasl.mechanism=SCRAM-SHA-256
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="anna" password="PASSWORD";
```

```sh
bin/kafka-topics.sh --bootstrap-server localhost:9093 --command-config client.properties --list
```

Clients based on librdkafka use these:

```properties
security.protocol=SASL_SSL
ssl.ca.location=/path/to/cert.pem
sasl.mechanism=SCRAM-SHA-256
sasl.username=anna
sasl.password=PASSWORD
```

If an authority has signed the certificate of the server, give the clients the certificate of this authority. Without `--users`, set `security.protocol=SSL` and
omit the lines that begin with `sasl`.

| Mechanism | Encrypted port | Port without encryption | Line in the file of users |
| --- | --- | --- | --- |
| SCRAM-SHA-256 | yes | yes | SCRAM-SHA-256 |
| SCRAM-SHA-512 | yes | yes | SCRAM-SHA-512 |
| PLAIN | yes | no | either of the two |

For PLAIN, Java clients name `org.apache.kafka.common.security.plain.PlainLoginModule` in `sasl.jaas.config`.

## Access rules

Without `--admin`, everyone who has signed in may do everything. With it, a user needs a rule for whatever it does, and only the administrators named there need
none:

```sh
velocior --listen 127.0.0.1:9092 --tls '[::]:9093' --cert cert.pem --key key.pem --users users --admin carla
```

The option may be given more than once, and every administrator needs a line in the file of users. The rules are those of Kafka, and the tools of Kafka change
them. Here carla allows anna to read the topic `orders` with the consumer group `app`. The file `admin.properties` looks like the one above, with the name and
the password of carla:

```sh
bin/kafka-acls.sh --bootstrap-server localhost:9093 --command-config admin.properties \
  --add --allow-principal User:anna --consumer --topic orders --group app
```

| Task | Options of `kafka-acls.sh` |
| --- | --- |
| Write to a topic, and create it if it is missing | `--add --allow-principal User:anna --producer --topic orders` |
| All topics that begin with `shop-` | `--topic shop- --resource-pattern-type prefixed` |
| Everybody | `--allow-principal 'User:*'` |
| Only from one address | `--allow-host 10.0.0.7` |
| Forbid something that another rule allows | `--add --deny-principal User:anna --operation Delete --topic orders` |
| Show all rules | `--list` |
| Remove a rule | The options with which it was added, with `--remove` instead of `--add` |

Users with the same task can share a role. A line in the file of users gives it to one of them, and then the rules name the role instead of each user, here with
`--allow-principal Role:readers`:

```sh
echo 'anna:ROLE:readers' >> users
```

What no rule is about is closed to everyone but the administrators. In Kafka, `allow.everyone.if.no.acl.found=true` opens it, and that is the
[default of Amazon MSK](https://docs.aws.amazon.com/msk/latest/developerguide/msk-default-configuration.html). Here the option `--without-rule allow` does the same:
everyone who has signed in may use a topic or a group until there is a rule about it.

A rule counts as soon as the command ends, and a change of roles within a minute, both also for clients that are connected already. Rules are stored in the log
like the records, so they are still there after a restart. With `--metrics`, the address for monitoring asks nobody for a name.

## Client certificates

With `--client-ca ca.pem`, clients on the encrypted port have to show a certificate that is signed by an authority in this file. The port without encryption
asks for none, and with `--users` clients have to sign in as well.

A Java client needs two more properties. `client.pem` contains the key of the client, followed by its certificate:

```properties
ssl.keystore.type=PEM
ssl.keystore.location=/path/to/client.pem
```

## Post-quantum key exchange

velocior uses the key exchange X25519MLKEM768 with clients that offer it. It combines X25519 with ML-KEM-768, which is designed to withstand quantum computers.
It needs TLS 1.3 and no option. Clients offer it by themselves from OpenSSL 3.5, Java 27 and Go 1.24 on. Others use X25519. With OpenSSL 3.5 or later, this
command shows what was agreed, for example `Negotiated TLS1.3 group: X25519MLKEM768`:

```sh
openssl s_client -connect localhost:9093 -CAfile cert.pem < /dev/null 2> /dev/null | grep 'TLS1.3 group'
```

## If it does not work

velocior does not log refused clients. The messages below are in the output of the client, except the last one.

| Message | What to do |
| --- | --- |
| `No subject alternative names matching IP address` | The certificate does not contain the address the client was told. Set `--advertise`. |
| `PKIX path building failed`, `certificate verify failed` | Check `ssl.truststore.location` or `ssl.ca.location`. In librdkafka, check the address too. |
| `The sign-in failed. Check the user name, the password and the mechanism.` | The user needs a line for this mechanism. A new line counts within a minute. |
| `Not authorized to access topics`, `Not authorized to access group`, `Cluster authorization failed` | The user needs a [rule](#access-rules) for this topic, this group or the server. |
| `Timed out waiting for a node assignment` | The client does not sign in, or it encrypts on the port without encryption. Check `security.protocol`. |
| `OutOfMemoryError: Java heap space` | The client uses the encrypted port without encryption. Set `security.protocol` to `SSL` or `SASL_SSL`. |
| `Failed to process post-handshake messages`, `alert certificate required` | With `--client-ca`, clients need a signed certificate of X.509 version 3. |
| `--admin carla: there is no such user yet` | velocior prints this at the start if the file of users has no line for an administrator. |
