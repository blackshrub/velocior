//! Kafka's error codes, as far as this server uses them.

macro_rules! errors {
    ($($name:ident = $code:literal, $text:literal;)*) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        #[repr(i16)]
        pub enum Error { $($name = $code),* }

        impl Error {
            pub fn text(self) -> &'static str {
                match self { $(Error::$name => $text),* }
            }
        }
    };
}

errors! {
    Unknown = -1, "The server hit an unexpected error.";
    None = 0, "";
    OffsetOutOfRange = 1, "The offset is outside the range the server keeps for this partition.";
    CorruptMessage = 2, "The checksum of the record batch is wrong.";
    UnknownTopicOrPartition = 3, "This topic or partition does not exist.";
    NotLeaderOrFollower = 6, "This server copies another one and takes no records of its own until that ends.";
    MessageTooLarge = 10, "The record batch is larger than max.message.bytes allows.";
    OffsetMetadataTooLarge = 12, "The text that came with the offset is too long.";
    InvalidTopic = 17, "The topic name is not allowed: use up to 249 letters, digits, dots, underscores and hyphens.";
    NotEnoughReplicas = 19, "Transactions have too many partitions open. Try again in a moment.";
    InvalidRequiredAcks = 21, "acks has to be -1, 0 or 1.";
    IllegalGeneration = 22, "The group has moved on to another generation.";
    InconsistentGroupProtocol = 23, "The member shares no assignment strategy with the group.";
    InvalidGroupId = 24, "The group id is not allowed.";
    UnknownMember = 25, "The group does not know this member.";
    InvalidSessionTimeout = 26, "The session timeout is outside the allowed range.";
    RebalanceInProgress = 27, "The group is rebalancing, so the member has to join again.";
    TopicNotAllowed = 29, "This user may not do this to the topic.";
    GroupNotAllowed = 30, "This user may not do this to the group.";
    ClusterNotAllowed = 31, "This user may not do this to the server.";
    InvalidTimestamp = 32, "The time of the record is outside the range the topic accepts.";
    UnsupportedSaslMechanism = 33, "The server does not offer this way to sign in.";
    IllegalSaslState = 34, "The request does not fit into the sign-in at this point.";
    UnsupportedVersion = 35, "The server does not support this version of the request.";
    TopicAlreadyExists = 36, "A topic with this name already exists.";
    InvalidPartitions = 37, "The number of partitions is not allowed.";
    InvalidReplicationFactor = 38, "The replication factor is larger than the number of servers.";
    InvalidReplicaAssignment = 39, "The replica assignment names a server that does not exist.";
    InvalidConfig = 40, "The configuration is not allowed.";
    InvalidRequest = 42, "The request contradicts itself.";
    PolicyViolation = 44, "The topic keeps the last record of each key, so nothing can be cut off.";
    OutOfOrderSequence = 45, "The producer skipped a sequence number.";
    InvalidProducerEpoch = 47, "A newer producer took over this producer id.";
    InvalidTxnState = 48, "The transaction was decided in the other way, or it does not hold this partition.";
    InvalidProducerIdMapping = 49, "The producer id does not belong to this transactional id.";
    InvalidTransactionTimeout = 50, "A transaction may take from 1 millisecond to what transaction.max.timeout.ms allows, usually 15 minutes.";
    ConcurrentTransactions = 51, "Too many transactions are open. Try again in a moment.";
    TransactionNotAllowed = 53, "This user may not use this transactional id.";
    NoRules = 54, "The server runs without --admin, so it has no access rules.";
    NotAttempted = 55, "Nothing was done, because something else in the request is wrong.";
    KafkaStorageError = 56, "The disk has no space for more records at the moment.";
    SaslAuthenticationFailed = 58, "The sign-in failed. Check the user name, the password and the mechanism.";
    NonEmptyGroup = 68, "The group still has members.";
    GroupIdNotFound = 69, "This group does not exist.";
    UnknownLeaderEpoch = 75, "The leader epoch is newer than the one the server knows.";
    MemberIdRequired = 79, "Join again with the member id from this response.";
    GroupMaxSizeReached = 81, "The group has reached its configured maximum size.";
    FencedInstanceId = 82, "Another member took over this group instance id.";
    GroupSubscribedToTopic = 86, "Consumers in this group still read from the topic.";
    InvalidRecord = 87, "The record batch is not valid. In a compacted topic every record needs a key.";
    UnstableOffsetCommit = 88, "A transaction that is not decided yet has a position for this partition.";
    ThrottlingQuotaExceeded = 89, "This client changes more partitions than it may. It has to wait a while.";
    ProducerFenced = 90, "A newer producer took over this transactional id, or the transaction ran out of time.";
    ResourceNotFound = 91, "There is no user with this name.";
    DuplicateResource = 92, "The request asks for this user twice.";
    UnknownTopicId = 100, "This topic id does not exist.";
    TransactionNotFound = 105, "Nobody has used this transactional id, or not for a long time.";
    FencedMemberEpoch = 110, "The group knows this member with another epoch. It has to give up its partitions and join again.";
    UnreleasedInstanceId = 111, "Another member still uses this group instance id.";
    UnsupportedAssignor = 112, "The server shares out partitions in one way, called uniform.";
    StaleMemberEpoch = 113, "The member has a new epoch, which it learns with its next heartbeat.";
    TransactionAbortable = 120, "The transaction does not hold this partition, so it can only be aborted.";
    InvalidRegularExpression = 128, "The pattern for names of topics is not a valid regular expression.";
}

impl Error {
    pub fn code(self) -> i16 {
        self as i16
    }

    /// The text for the clients: nothing when there is no error.
    pub fn message(self) -> Option<&'static str> {
        (self != Error::None).then(|| self.text())
    }
}
