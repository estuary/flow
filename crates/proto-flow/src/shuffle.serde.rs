impl serde::Serialize for CollectionPartitions {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.collection.is_some() {
            len += 1;
        }
        if self.partition_selector.is_some() {
            len += 1;
        }
        if self.not_before.is_some() {
            len += 1;
        }
        if self.not_after.is_some() {
            len += 1;
        }
        let mut struct_ser = serializer.serialize_struct("shuffle.CollectionPartitions", len)?;
        if let Some(v) = self.collection.as_ref() {
            struct_ser.serialize_field("collection", v)?;
        }
        if let Some(v) = self.partition_selector.as_ref() {
            struct_ser.serialize_field("partitionSelector", v)?;
        }
        if let Some(v) = self.not_before.as_ref() {
            struct_ser.serialize_field("notBefore", v)?;
        }
        if let Some(v) = self.not_after.as_ref() {
            struct_ser.serialize_field("notAfter", v)?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for CollectionPartitions {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[
            "collection",
            "partition_selector",
            "partitionSelector",
            "not_before",
            "notBefore",
            "not_after",
            "notAfter",
        ];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            Collection,
            PartitionSelector,
            NotBefore,
            NotAfter,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "collection" => Ok(GeneratedField::Collection),
                            "partitionSelector" | "partition_selector" => {
                                Ok(GeneratedField::PartitionSelector)
                            }
                            "notBefore" | "not_before" => Ok(GeneratedField::NotBefore),
                            "notAfter" | "not_after" => Ok(GeneratedField::NotAfter),
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = CollectionPartitions;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.CollectionPartitions")
            }

            fn visit_map<V>(
                self,
                mut map_: V,
            ) -> std::result::Result<CollectionPartitions, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut collection__ = None;
                let mut partition_selector__ = None;
                let mut not_before__ = None;
                let mut not_after__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::Collection => {
                            if collection__.is_some() {
                                return Err(serde::de::Error::duplicate_field("collection"));
                            }
                            collection__ = map_.next_value()?;
                        }
                        GeneratedField::PartitionSelector => {
                            if partition_selector__.is_some() {
                                return Err(serde::de::Error::duplicate_field("partitionSelector"));
                            }
                            partition_selector__ = map_.next_value()?;
                        }
                        GeneratedField::NotBefore => {
                            if not_before__.is_some() {
                                return Err(serde::de::Error::duplicate_field("notBefore"));
                            }
                            not_before__ = map_.next_value()?;
                        }
                        GeneratedField::NotAfter => {
                            if not_after__.is_some() {
                                return Err(serde::de::Error::duplicate_field("notAfter"));
                            }
                            not_after__ = map_.next_value()?;
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(CollectionPartitions {
                    collection: collection__,
                    partition_selector: partition_selector__,
                    not_before: not_before__,
                    not_after: not_after__,
                })
            }
        }
        deserializer.deserialize_struct("shuffle.CollectionPartitions", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for Frontier {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if !self.journals.is_empty() {
            len += 1;
        }
        if !self.flushed_lsn.is_empty() {
            len += 1;
        }
        if !self.latest_backfill_begin.is_empty() {
            len += 1;
        }
        if !self.latest_backfill_complete.is_empty() {
            len += 1;
        }
        let mut struct_ser = serializer.serialize_struct("shuffle.Frontier", len)?;
        if !self.journals.is_empty() {
            struct_ser.serialize_field("journals", &self.journals)?;
        }
        if !self.flushed_lsn.is_empty() {
            struct_ser.serialize_field(
                "flushedLsn",
                &self
                    .flushed_lsn
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>(),
            )?;
        }
        if !self.latest_backfill_begin.is_empty() {
            struct_ser.serialize_field("latestBackfillBegin", &self.latest_backfill_begin)?;
        }
        if !self.latest_backfill_complete.is_empty() {
            struct_ser.serialize_field("latestBackfillComplete", &self.latest_backfill_complete)?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for Frontier {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[
            "journals",
            "flushed_lsn",
            "flushedLsn",
            "latest_backfill_begin",
            "latestBackfillBegin",
            "latest_backfill_complete",
            "latestBackfillComplete",
        ];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            Journals,
            FlushedLsn,
            LatestBackfillBegin,
            LatestBackfillComplete,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "journals" => Ok(GeneratedField::Journals),
                            "flushedLsn" | "flushed_lsn" => Ok(GeneratedField::FlushedLsn),
                            "latestBackfillBegin" | "latest_backfill_begin" => {
                                Ok(GeneratedField::LatestBackfillBegin)
                            }
                            "latestBackfillComplete" | "latest_backfill_complete" => {
                                Ok(GeneratedField::LatestBackfillComplete)
                            }
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = Frontier;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.Frontier")
            }

            fn visit_map<V>(self, mut map_: V) -> std::result::Result<Frontier, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut journals__ = None;
                let mut flushed_lsn__ = None;
                let mut latest_backfill_begin__ = None;
                let mut latest_backfill_complete__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::Journals => {
                            if journals__.is_some() {
                                return Err(serde::de::Error::duplicate_field("journals"));
                            }
                            journals__ = Some(map_.next_value()?);
                        }
                        GeneratedField::FlushedLsn => {
                            if flushed_lsn__.is_some() {
                                return Err(serde::de::Error::duplicate_field("flushedLsn"));
                            }
                            flushed_lsn__ = Some(
                                map_.next_value::<Vec<::pbjson::private::NumberDeserialize<_>>>()?
                                    .into_iter()
                                    .map(|x| x.0)
                                    .collect(),
                            );
                        }
                        GeneratedField::LatestBackfillBegin => {
                            if latest_backfill_begin__.is_some() {
                                return Err(serde::de::Error::duplicate_field(
                                    "latestBackfillBegin",
                                ));
                            }
                            latest_backfill_begin__ = Some(map_.next_value()?);
                        }
                        GeneratedField::LatestBackfillComplete => {
                            if latest_backfill_complete__.is_some() {
                                return Err(serde::de::Error::duplicate_field(
                                    "latestBackfillComplete",
                                ));
                            }
                            latest_backfill_complete__ = Some(map_.next_value()?);
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(Frontier {
                    journals: journals__.unwrap_or_default(),
                    flushed_lsn: flushed_lsn__.unwrap_or_default(),
                    latest_backfill_begin: latest_backfill_begin__.unwrap_or_default(),
                    latest_backfill_complete: latest_backfill_complete__.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct("shuffle.Frontier", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for frontier::BackfillBegin {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.binding != 0 {
            len += 1;
        }
        if self.clock != 0 {
            len += 1;
        }
        let mut struct_ser = serializer.serialize_struct("shuffle.Frontier.BackfillBegin", len)?;
        if self.binding != 0 {
            struct_ser.serialize_field("binding", &self.binding)?;
        }
        if self.clock != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field("clock", ToString::to_string(&self.clock).as_str())?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for frontier::BackfillBegin {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &["binding", "clock"];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            Binding,
            Clock,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "binding" => Ok(GeneratedField::Binding),
                            "clock" => Ok(GeneratedField::Clock),
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = frontier::BackfillBegin;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.Frontier.BackfillBegin")
            }

            fn visit_map<V>(
                self,
                mut map_: V,
            ) -> std::result::Result<frontier::BackfillBegin, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut binding__ = None;
                let mut clock__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::Binding => {
                            if binding__.is_some() {
                                return Err(serde::de::Error::duplicate_field("binding"));
                            }
                            binding__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Clock => {
                            if clock__.is_some() {
                                return Err(serde::de::Error::duplicate_field("clock"));
                            }
                            clock__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(frontier::BackfillBegin {
                    binding: binding__.unwrap_or_default(),
                    clock: clock__.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct("shuffle.Frontier.BackfillBegin", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for frontier::BackfillComplete {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.binding != 0 {
            len += 1;
        }
        if self.clock != 0 {
            len += 1;
        }
        let mut struct_ser =
            serializer.serialize_struct("shuffle.Frontier.BackfillComplete", len)?;
        if self.binding != 0 {
            struct_ser.serialize_field("binding", &self.binding)?;
        }
        if self.clock != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field("clock", ToString::to_string(&self.clock).as_str())?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for frontier::BackfillComplete {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &["binding", "clock"];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            Binding,
            Clock,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "binding" => Ok(GeneratedField::Binding),
                            "clock" => Ok(GeneratedField::Clock),
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = frontier::BackfillComplete;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.Frontier.BackfillComplete")
            }

            fn visit_map<V>(
                self,
                mut map_: V,
            ) -> std::result::Result<frontier::BackfillComplete, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut binding__ = None;
                let mut clock__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::Binding => {
                            if binding__.is_some() {
                                return Err(serde::de::Error::duplicate_field("binding"));
                            }
                            binding__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Clock => {
                            if clock__.is_some() {
                                return Err(serde::de::Error::duplicate_field("clock"));
                            }
                            clock__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(frontier::BackfillComplete {
                    binding: binding__.unwrap_or_default(),
                    clock: clock__.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct(
            "shuffle.Frontier.BackfillComplete",
            FIELDS,
            GeneratedVisitor,
        )
    }
}
impl serde::Serialize for JournalFrontier {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.journal_name_truncate_delta != 0 {
            len += 1;
        }
        if !self.journal_name_suffix.is_empty() {
            len += 1;
        }
        if self.binding != 0 {
            len += 1;
        }
        if self.bytes_read_delta != 0 {
            len += 1;
        }
        if self.bytes_behind_delta != 0 {
            len += 1;
        }
        if !self.producers.is_empty() {
            len += 1;
        }
        if self.gap_floor != 0 {
            len += 1;
        }
        let mut struct_ser = serializer.serialize_struct("shuffle.JournalFrontier", len)?;
        if self.journal_name_truncate_delta != 0 {
            struct_ser.serialize_field(
                "journalNameTruncateDelta",
                &self.journal_name_truncate_delta,
            )?;
        }
        if !self.journal_name_suffix.is_empty() {
            struct_ser.serialize_field("journalNameSuffix", &self.journal_name_suffix)?;
        }
        if self.binding != 0 {
            struct_ser.serialize_field("binding", &self.binding)?;
        }
        if self.bytes_read_delta != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field(
                "bytesReadDelta",
                ToString::to_string(&self.bytes_read_delta).as_str(),
            )?;
        }
        if self.bytes_behind_delta != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field(
                "bytesBehindDelta",
                ToString::to_string(&self.bytes_behind_delta).as_str(),
            )?;
        }
        if !self.producers.is_empty() {
            struct_ser.serialize_field("producers", &self.producers)?;
        }
        if self.gap_floor != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser
                .serialize_field("gapFloor", ToString::to_string(&self.gap_floor).as_str())?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for JournalFrontier {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[
            "journal_name_truncate_delta",
            "journalNameTruncateDelta",
            "journal_name_suffix",
            "journalNameSuffix",
            "binding",
            "bytes_read_delta",
            "bytesReadDelta",
            "bytes_behind_delta",
            "bytesBehindDelta",
            "producers",
            "gap_floor",
            "gapFloor",
        ];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            JournalNameTruncateDelta,
            JournalNameSuffix,
            Binding,
            BytesReadDelta,
            BytesBehindDelta,
            Producers,
            GapFloor,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "journalNameTruncateDelta" | "journal_name_truncate_delta" => {
                                Ok(GeneratedField::JournalNameTruncateDelta)
                            }
                            "journalNameSuffix" | "journal_name_suffix" => {
                                Ok(GeneratedField::JournalNameSuffix)
                            }
                            "binding" => Ok(GeneratedField::Binding),
                            "bytesReadDelta" | "bytes_read_delta" => {
                                Ok(GeneratedField::BytesReadDelta)
                            }
                            "bytesBehindDelta" | "bytes_behind_delta" => {
                                Ok(GeneratedField::BytesBehindDelta)
                            }
                            "producers" => Ok(GeneratedField::Producers),
                            "gapFloor" | "gap_floor" => Ok(GeneratedField::GapFloor),
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = JournalFrontier;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.JournalFrontier")
            }

            fn visit_map<V>(self, mut map_: V) -> std::result::Result<JournalFrontier, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut journal_name_truncate_delta__ = None;
                let mut journal_name_suffix__ = None;
                let mut binding__ = None;
                let mut bytes_read_delta__ = None;
                let mut bytes_behind_delta__ = None;
                let mut producers__ = None;
                let mut gap_floor__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::JournalNameTruncateDelta => {
                            if journal_name_truncate_delta__.is_some() {
                                return Err(serde::de::Error::duplicate_field(
                                    "journalNameTruncateDelta",
                                ));
                            }
                            journal_name_truncate_delta__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::JournalNameSuffix => {
                            if journal_name_suffix__.is_some() {
                                return Err(serde::de::Error::duplicate_field("journalNameSuffix"));
                            }
                            journal_name_suffix__ = Some(map_.next_value()?);
                        }
                        GeneratedField::Binding => {
                            if binding__.is_some() {
                                return Err(serde::de::Error::duplicate_field("binding"));
                            }
                            binding__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::BytesReadDelta => {
                            if bytes_read_delta__.is_some() {
                                return Err(serde::de::Error::duplicate_field("bytesReadDelta"));
                            }
                            bytes_read_delta__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::BytesBehindDelta => {
                            if bytes_behind_delta__.is_some() {
                                return Err(serde::de::Error::duplicate_field("bytesBehindDelta"));
                            }
                            bytes_behind_delta__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Producers => {
                            if producers__.is_some() {
                                return Err(serde::de::Error::duplicate_field("producers"));
                            }
                            producers__ = Some(map_.next_value()?);
                        }
                        GeneratedField::GapFloor => {
                            if gap_floor__.is_some() {
                                return Err(serde::de::Error::duplicate_field("gapFloor"));
                            }
                            gap_floor__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(JournalFrontier {
                    journal_name_truncate_delta: journal_name_truncate_delta__.unwrap_or_default(),
                    journal_name_suffix: journal_name_suffix__.unwrap_or_default(),
                    binding: binding__.unwrap_or_default(),
                    bytes_read_delta: bytes_read_delta__.unwrap_or_default(),
                    bytes_behind_delta: bytes_behind_delta__.unwrap_or_default(),
                    producers: producers__.unwrap_or_default(),
                    gap_floor: gap_floor__.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct("shuffle.JournalFrontier", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for LogRequest {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.open.is_some() {
            len += 1;
        }
        if !self.appends.is_empty() {
            len += 1;
        }
        if self.barrier.is_some() {
            len += 1;
        }
        if !self.chunk.is_empty() {
            len += 1;
        }
        if self.remaining != 0 {
            len += 1;
        }
        let mut struct_ser = serializer.serialize_struct("shuffle.LogRequest", len)?;
        if let Some(v) = self.open.as_ref() {
            struct_ser.serialize_field("open", v)?;
        }
        if !self.appends.is_empty() {
            struct_ser.serialize_field("appends", &self.appends)?;
        }
        if let Some(v) = self.barrier.as_ref() {
            struct_ser.serialize_field("barrier", v)?;
        }
        if !self.chunk.is_empty() {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field(
                "chunk",
                pbjson::private::base64::encode(&self.chunk).as_str(),
            )?;
        }
        if self.remaining != 0 {
            struct_ser.serialize_field("remaining", &self.remaining)?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for LogRequest {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &["open", "appends", "barrier", "chunk", "remaining"];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            Open,
            Appends,
            Barrier,
            Chunk,
            Remaining,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "open" => Ok(GeneratedField::Open),
                            "appends" => Ok(GeneratedField::Appends),
                            "barrier" => Ok(GeneratedField::Barrier),
                            "chunk" => Ok(GeneratedField::Chunk),
                            "remaining" => Ok(GeneratedField::Remaining),
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = LogRequest;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.LogRequest")
            }

            fn visit_map<V>(self, mut map_: V) -> std::result::Result<LogRequest, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut open__ = None;
                let mut appends__ = None;
                let mut barrier__ = None;
                let mut chunk__ = None;
                let mut remaining__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::Open => {
                            if open__.is_some() {
                                return Err(serde::de::Error::duplicate_field("open"));
                            }
                            open__ = map_.next_value()?;
                        }
                        GeneratedField::Appends => {
                            if appends__.is_some() {
                                return Err(serde::de::Error::duplicate_field("appends"));
                            }
                            appends__ = Some(map_.next_value()?);
                        }
                        GeneratedField::Barrier => {
                            if barrier__.is_some() {
                                return Err(serde::de::Error::duplicate_field("barrier"));
                            }
                            barrier__ = map_.next_value()?;
                        }
                        GeneratedField::Chunk => {
                            if chunk__.is_some() {
                                return Err(serde::de::Error::duplicate_field("chunk"));
                            }
                            chunk__ = Some(
                                map_.next_value::<::pbjson::private::BytesDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Remaining => {
                            if remaining__.is_some() {
                                return Err(serde::de::Error::duplicate_field("remaining"));
                            }
                            remaining__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(LogRequest {
                    open: open__,
                    appends: appends__.unwrap_or_default(),
                    barrier: barrier__,
                    chunk: chunk__.unwrap_or_default(),
                    remaining: remaining__.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct("shuffle.LogRequest", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for log_request::Append {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.journal_name_truncate_delta != 0 {
            len += 1;
        }
        if !self.journal_name_suffix.is_empty() {
            len += 1;
        }
        if self.binding != 0 {
            len += 1;
        }
        if self.read_delay != 0 {
            len += 1;
        }
        if self.producer != 0 {
            len += 1;
        }
        if self.clock != 0 {
            len += 1;
        }
        if self.flags != 0 {
            len += 1;
        }
        if !self.packed_key.is_empty() {
            len += 1;
        }
        if !self.doc_archived.is_empty() {
            len += 1;
        }
        if self.source_byte_length != 0 {
            len += 1;
        }
        let mut struct_ser = serializer.serialize_struct("shuffle.LogRequest.Append", len)?;
        if self.journal_name_truncate_delta != 0 {
            struct_ser.serialize_field(
                "journalNameTruncateDelta",
                &self.journal_name_truncate_delta,
            )?;
        }
        if !self.journal_name_suffix.is_empty() {
            struct_ser.serialize_field("journalNameSuffix", &self.journal_name_suffix)?;
        }
        if self.binding != 0 {
            struct_ser.serialize_field("binding", &self.binding)?;
        }
        if self.read_delay != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser
                .serialize_field("readDelay", ToString::to_string(&self.read_delay).as_str())?;
        }
        if self.producer != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field("producer", ToString::to_string(&self.producer).as_str())?;
        }
        if self.clock != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field("clock", ToString::to_string(&self.clock).as_str())?;
        }
        if self.flags != 0 {
            struct_ser.serialize_field("flags", &self.flags)?;
        }
        if !self.packed_key.is_empty() {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field(
                "packedKey",
                pbjson::private::base64::encode(&self.packed_key).as_str(),
            )?;
        }
        if !self.doc_archived.is_empty() {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field(
                "docArchived",
                pbjson::private::base64::encode(&self.doc_archived).as_str(),
            )?;
        }
        if self.source_byte_length != 0 {
            struct_ser.serialize_field("sourceByteLength", &self.source_byte_length)?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for log_request::Append {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[
            "journal_name_truncate_delta",
            "journalNameTruncateDelta",
            "journal_name_suffix",
            "journalNameSuffix",
            "binding",
            "read_delay",
            "readDelay",
            "producer",
            "clock",
            "flags",
            "packed_key",
            "packedKey",
            "doc_archived",
            "docArchived",
            "source_byte_length",
            "sourceByteLength",
        ];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            JournalNameTruncateDelta,
            JournalNameSuffix,
            Binding,
            ReadDelay,
            Producer,
            Clock,
            Flags,
            PackedKey,
            DocArchived,
            SourceByteLength,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "journalNameTruncateDelta" | "journal_name_truncate_delta" => {
                                Ok(GeneratedField::JournalNameTruncateDelta)
                            }
                            "journalNameSuffix" | "journal_name_suffix" => {
                                Ok(GeneratedField::JournalNameSuffix)
                            }
                            "binding" => Ok(GeneratedField::Binding),
                            "readDelay" | "read_delay" => Ok(GeneratedField::ReadDelay),
                            "producer" => Ok(GeneratedField::Producer),
                            "clock" => Ok(GeneratedField::Clock),
                            "flags" => Ok(GeneratedField::Flags),
                            "packedKey" | "packed_key" => Ok(GeneratedField::PackedKey),
                            "docArchived" | "doc_archived" => Ok(GeneratedField::DocArchived),
                            "sourceByteLength" | "source_byte_length" => {
                                Ok(GeneratedField::SourceByteLength)
                            }
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = log_request::Append;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.LogRequest.Append")
            }

            fn visit_map<V>(self, mut map_: V) -> std::result::Result<log_request::Append, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut journal_name_truncate_delta__ = None;
                let mut journal_name_suffix__ = None;
                let mut binding__ = None;
                let mut read_delay__ = None;
                let mut producer__ = None;
                let mut clock__ = None;
                let mut flags__ = None;
                let mut packed_key__ = None;
                let mut doc_archived__ = None;
                let mut source_byte_length__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::JournalNameTruncateDelta => {
                            if journal_name_truncate_delta__.is_some() {
                                return Err(serde::de::Error::duplicate_field(
                                    "journalNameTruncateDelta",
                                ));
                            }
                            journal_name_truncate_delta__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::JournalNameSuffix => {
                            if journal_name_suffix__.is_some() {
                                return Err(serde::de::Error::duplicate_field("journalNameSuffix"));
                            }
                            journal_name_suffix__ = Some(map_.next_value()?);
                        }
                        GeneratedField::Binding => {
                            if binding__.is_some() {
                                return Err(serde::de::Error::duplicate_field("binding"));
                            }
                            binding__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::ReadDelay => {
                            if read_delay__.is_some() {
                                return Err(serde::de::Error::duplicate_field("readDelay"));
                            }
                            read_delay__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Producer => {
                            if producer__.is_some() {
                                return Err(serde::de::Error::duplicate_field("producer"));
                            }
                            producer__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Clock => {
                            if clock__.is_some() {
                                return Err(serde::de::Error::duplicate_field("clock"));
                            }
                            clock__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Flags => {
                            if flags__.is_some() {
                                return Err(serde::de::Error::duplicate_field("flags"));
                            }
                            flags__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::PackedKey => {
                            if packed_key__.is_some() {
                                return Err(serde::de::Error::duplicate_field("packedKey"));
                            }
                            packed_key__ = Some(
                                map_.next_value::<::pbjson::private::BytesDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::DocArchived => {
                            if doc_archived__.is_some() {
                                return Err(serde::de::Error::duplicate_field("docArchived"));
                            }
                            doc_archived__ = Some(
                                map_.next_value::<::pbjson::private::BytesDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::SourceByteLength => {
                            if source_byte_length__.is_some() {
                                return Err(serde::de::Error::duplicate_field("sourceByteLength"));
                            }
                            source_byte_length__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(log_request::Append {
                    journal_name_truncate_delta: journal_name_truncate_delta__.unwrap_or_default(),
                    journal_name_suffix: journal_name_suffix__.unwrap_or_default(),
                    binding: binding__.unwrap_or_default(),
                    read_delay: read_delay__.unwrap_or_default(),
                    producer: producer__.unwrap_or_default(),
                    clock: clock__.unwrap_or_default(),
                    flags: flags__.unwrap_or_default(),
                    packed_key: packed_key__.unwrap_or_default(),
                    doc_archived: doc_archived__.unwrap_or_default(),
                    source_byte_length: source_byte_length__.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct("shuffle.LogRequest.Append", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for log_request::Barrier {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.flush_cycle != 0 {
            len += 1;
        }
        if self.adjusted_clock != 0 {
            len += 1;
        }
        if self.quota != 0 {
            len += 1;
        }
        if self.caught_up {
            len += 1;
        }
        let mut struct_ser = serializer.serialize_struct("shuffle.LogRequest.Barrier", len)?;
        if self.flush_cycle != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field(
                "flushCycle",
                ToString::to_string(&self.flush_cycle).as_str(),
            )?;
        }
        if self.adjusted_clock != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field(
                "adjustedClock",
                ToString::to_string(&self.adjusted_clock).as_str(),
            )?;
        }
        if self.quota != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field("quota", ToString::to_string(&self.quota).as_str())?;
        }
        if self.caught_up {
            struct_ser.serialize_field("caughtUp", &self.caught_up)?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for log_request::Barrier {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[
            "flush_cycle",
            "flushCycle",
            "adjusted_clock",
            "adjustedClock",
            "quota",
            "caught_up",
            "caughtUp",
        ];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            FlushCycle,
            AdjustedClock,
            Quota,
            CaughtUp,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "flushCycle" | "flush_cycle" => Ok(GeneratedField::FlushCycle),
                            "adjustedClock" | "adjusted_clock" => Ok(GeneratedField::AdjustedClock),
                            "quota" => Ok(GeneratedField::Quota),
                            "caughtUp" | "caught_up" => Ok(GeneratedField::CaughtUp),
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = log_request::Barrier;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.LogRequest.Barrier")
            }

            fn visit_map<V>(
                self,
                mut map_: V,
            ) -> std::result::Result<log_request::Barrier, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut flush_cycle__ = None;
                let mut adjusted_clock__ = None;
                let mut quota__ = None;
                let mut caught_up__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::FlushCycle => {
                            if flush_cycle__.is_some() {
                                return Err(serde::de::Error::duplicate_field("flushCycle"));
                            }
                            flush_cycle__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::AdjustedClock => {
                            if adjusted_clock__.is_some() {
                                return Err(serde::de::Error::duplicate_field("adjustedClock"));
                            }
                            adjusted_clock__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Quota => {
                            if quota__.is_some() {
                                return Err(serde::de::Error::duplicate_field("quota"));
                            }
                            quota__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::CaughtUp => {
                            if caught_up__.is_some() {
                                return Err(serde::de::Error::duplicate_field("caughtUp"));
                            }
                            caught_up__ = Some(map_.next_value()?);
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(log_request::Barrier {
                    flush_cycle: flush_cycle__.unwrap_or_default(),
                    adjusted_clock: adjusted_clock__.unwrap_or_default(),
                    quota: quota__.unwrap_or_default(),
                    caught_up: caught_up__.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct("shuffle.LogRequest.Barrier", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for log_request::Open {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.session_id != 0 {
            len += 1;
        }
        if !self.shards.is_empty() {
            len += 1;
        }
        if self.slice_shard_index != 0 {
            len += 1;
        }
        if self.log_shard_index != 0 {
            len += 1;
        }
        if self.priority != 0 {
            len += 1;
        }
        if !self.priorities.is_empty() {
            len += 1;
        }
        let mut struct_ser = serializer.serialize_struct("shuffle.LogRequest.Open", len)?;
        if self.session_id != 0 {
            struct_ser.serialize_field("sessionId", &self.session_id)?;
        }
        if !self.shards.is_empty() {
            struct_ser.serialize_field("shards", &self.shards)?;
        }
        if self.slice_shard_index != 0 {
            struct_ser.serialize_field("sliceShardIndex", &self.slice_shard_index)?;
        }
        if self.log_shard_index != 0 {
            struct_ser.serialize_field("logShardIndex", &self.log_shard_index)?;
        }
        if self.priority != 0 {
            struct_ser.serialize_field("priority", &self.priority)?;
        }
        if !self.priorities.is_empty() {
            struct_ser.serialize_field("priorities", &self.priorities)?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for log_request::Open {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[
            "session_id",
            "sessionId",
            "shards",
            "slice_shard_index",
            "sliceShardIndex",
            "log_shard_index",
            "logShardIndex",
            "priority",
            "priorities",
        ];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            SessionId,
            Shards,
            SliceShardIndex,
            LogShardIndex,
            Priority,
            Priorities,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "sessionId" | "session_id" => Ok(GeneratedField::SessionId),
                            "shards" => Ok(GeneratedField::Shards),
                            "sliceShardIndex" | "slice_shard_index" => {
                                Ok(GeneratedField::SliceShardIndex)
                            }
                            "logShardIndex" | "log_shard_index" => {
                                Ok(GeneratedField::LogShardIndex)
                            }
                            "priority" => Ok(GeneratedField::Priority),
                            "priorities" => Ok(GeneratedField::Priorities),
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = log_request::Open;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.LogRequest.Open")
            }

            fn visit_map<V>(self, mut map_: V) -> std::result::Result<log_request::Open, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut session_id__ = None;
                let mut shards__ = None;
                let mut slice_shard_index__ = None;
                let mut log_shard_index__ = None;
                let mut priority__ = None;
                let mut priorities__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::SessionId => {
                            if session_id__.is_some() {
                                return Err(serde::de::Error::duplicate_field("sessionId"));
                            }
                            session_id__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Shards => {
                            if shards__.is_some() {
                                return Err(serde::de::Error::duplicate_field("shards"));
                            }
                            shards__ = Some(map_.next_value()?);
                        }
                        GeneratedField::SliceShardIndex => {
                            if slice_shard_index__.is_some() {
                                return Err(serde::de::Error::duplicate_field("sliceShardIndex"));
                            }
                            slice_shard_index__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::LogShardIndex => {
                            if log_shard_index__.is_some() {
                                return Err(serde::de::Error::duplicate_field("logShardIndex"));
                            }
                            log_shard_index__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Priority => {
                            if priority__.is_some() {
                                return Err(serde::de::Error::duplicate_field("priority"));
                            }
                            priority__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Priorities => {
                            if priorities__.is_some() {
                                return Err(serde::de::Error::duplicate_field("priorities"));
                            }
                            priorities__ = Some(
                                map_.next_value::<Vec<::pbjson::private::NumberDeserialize<_>>>()?
                                    .into_iter()
                                    .map(|x| x.0)
                                    .collect(),
                            );
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(log_request::Open {
                    session_id: session_id__.unwrap_or_default(),
                    shards: shards__.unwrap_or_default(),
                    slice_shard_index: slice_shard_index__.unwrap_or_default(),
                    log_shard_index: log_shard_index__.unwrap_or_default(),
                    priority: priority__.unwrap_or_default(),
                    priorities: priorities__.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct("shuffle.LogRequest.Open", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for LogResponse {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.opened.is_some() {
            len += 1;
        }
        if self.flushed.is_some() {
            len += 1;
        }
        if self.acked.is_some() {
            len += 1;
        }
        if !self.chunk.is_empty() {
            len += 1;
        }
        if self.remaining != 0 {
            len += 1;
        }
        let mut struct_ser = serializer.serialize_struct("shuffle.LogResponse", len)?;
        if let Some(v) = self.opened.as_ref() {
            struct_ser.serialize_field("opened", v)?;
        }
        if let Some(v) = self.flushed.as_ref() {
            struct_ser.serialize_field("flushed", v)?;
        }
        if let Some(v) = self.acked.as_ref() {
            struct_ser.serialize_field("acked", v)?;
        }
        if !self.chunk.is_empty() {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field(
                "chunk",
                pbjson::private::base64::encode(&self.chunk).as_str(),
            )?;
        }
        if self.remaining != 0 {
            struct_ser.serialize_field("remaining", &self.remaining)?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for LogResponse {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &["opened", "flushed", "acked", "chunk", "remaining"];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            Opened,
            Flushed,
            Acked,
            Chunk,
            Remaining,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "opened" => Ok(GeneratedField::Opened),
                            "flushed" => Ok(GeneratedField::Flushed),
                            "acked" => Ok(GeneratedField::Acked),
                            "chunk" => Ok(GeneratedField::Chunk),
                            "remaining" => Ok(GeneratedField::Remaining),
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = LogResponse;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.LogResponse")
            }

            fn visit_map<V>(self, mut map_: V) -> std::result::Result<LogResponse, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut opened__ = None;
                let mut flushed__ = None;
                let mut acked__ = None;
                let mut chunk__ = None;
                let mut remaining__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::Opened => {
                            if opened__.is_some() {
                                return Err(serde::de::Error::duplicate_field("opened"));
                            }
                            opened__ = map_.next_value()?;
                        }
                        GeneratedField::Flushed => {
                            if flushed__.is_some() {
                                return Err(serde::de::Error::duplicate_field("flushed"));
                            }
                            flushed__ = map_.next_value()?;
                        }
                        GeneratedField::Acked => {
                            if acked__.is_some() {
                                return Err(serde::de::Error::duplicate_field("acked"));
                            }
                            acked__ = map_.next_value()?;
                        }
                        GeneratedField::Chunk => {
                            if chunk__.is_some() {
                                return Err(serde::de::Error::duplicate_field("chunk"));
                            }
                            chunk__ = Some(
                                map_.next_value::<::pbjson::private::BytesDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Remaining => {
                            if remaining__.is_some() {
                                return Err(serde::de::Error::duplicate_field("remaining"));
                            }
                            remaining__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(LogResponse {
                    opened: opened__,
                    flushed: flushed__,
                    acked: acked__,
                    chunk: chunk__.unwrap_or_default(),
                    remaining: remaining__.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct("shuffle.LogResponse", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for log_response::Acked {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.quota != 0 {
            len += 1;
        }
        let mut struct_ser = serializer.serialize_struct("shuffle.LogResponse.Acked", len)?;
        if self.quota != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field("quota", ToString::to_string(&self.quota).as_str())?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for log_response::Acked {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &["quota"];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            Quota,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "quota" => Ok(GeneratedField::Quota),
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = log_response::Acked;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.LogResponse.Acked")
            }

            fn visit_map<V>(self, mut map_: V) -> std::result::Result<log_response::Acked, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut quota__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::Quota => {
                            if quota__.is_some() {
                                return Err(serde::de::Error::duplicate_field("quota"));
                            }
                            quota__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(log_response::Acked {
                    quota: quota__.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct("shuffle.LogResponse.Acked", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for log_response::Flushed {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.cycle != 0 {
            len += 1;
        }
        if self.flushed_lsn != 0 {
            len += 1;
        }
        let mut struct_ser = serializer.serialize_struct("shuffle.LogResponse.Flushed", len)?;
        if self.cycle != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field("cycle", ToString::to_string(&self.cycle).as_str())?;
        }
        if self.flushed_lsn != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field(
                "flushedLsn",
                ToString::to_string(&self.flushed_lsn).as_str(),
            )?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for log_response::Flushed {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &["cycle", "flushed_lsn", "flushedLsn"];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            Cycle,
            FlushedLsn,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "cycle" => Ok(GeneratedField::Cycle),
                            "flushedLsn" | "flushed_lsn" => Ok(GeneratedField::FlushedLsn),
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = log_response::Flushed;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.LogResponse.Flushed")
            }

            fn visit_map<V>(
                self,
                mut map_: V,
            ) -> std::result::Result<log_response::Flushed, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut cycle__ = None;
                let mut flushed_lsn__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::Cycle => {
                            if cycle__.is_some() {
                                return Err(serde::de::Error::duplicate_field("cycle"));
                            }
                            cycle__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::FlushedLsn => {
                            if flushed_lsn__.is_some() {
                                return Err(serde::de::Error::duplicate_field("flushedLsn"));
                            }
                            flushed_lsn__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(log_response::Flushed {
                    cycle: cycle__.unwrap_or_default(),
                    flushed_lsn: flushed_lsn__.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct("shuffle.LogResponse.Flushed", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for log_response::Opened {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let len = 0;
        let struct_ser = serializer.serialize_struct("shuffle.LogResponse.Opened", len)?;
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for log_response::Opened {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        Ok(GeneratedField::__SkipField__)
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = log_response::Opened;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.LogResponse.Opened")
            }

            fn visit_map<V>(
                self,
                mut map_: V,
            ) -> std::result::Result<log_response::Opened, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                while map_.next_key::<GeneratedField>()?.is_some() {
                    let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                }
                Ok(log_response::Opened {})
            }
        }
        deserializer.deserialize_struct("shuffle.LogResponse.Opened", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for ProducerFrontier {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.producer != 0 {
            len += 1;
        }
        if self.last_commit != 0 {
            len += 1;
        }
        if self.hinted_commit != 0 {
            len += 1;
        }
        if self.offset != 0 {
            len += 1;
        }
        let mut struct_ser = serializer.serialize_struct("shuffle.ProducerFrontier", len)?;
        if self.producer != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field("producer", ToString::to_string(&self.producer).as_str())?;
        }
        if self.last_commit != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field(
                "lastCommit",
                ToString::to_string(&self.last_commit).as_str(),
            )?;
        }
        if self.hinted_commit != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field(
                "hintedCommit",
                ToString::to_string(&self.hinted_commit).as_str(),
            )?;
        }
        if self.offset != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field("offset", ToString::to_string(&self.offset).as_str())?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for ProducerFrontier {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[
            "producer",
            "last_commit",
            "lastCommit",
            "hinted_commit",
            "hintedCommit",
            "offset",
        ];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            Producer,
            LastCommit,
            HintedCommit,
            Offset,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "producer" => Ok(GeneratedField::Producer),
                            "lastCommit" | "last_commit" => Ok(GeneratedField::LastCommit),
                            "hintedCommit" | "hinted_commit" => Ok(GeneratedField::HintedCommit),
                            "offset" => Ok(GeneratedField::Offset),
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = ProducerFrontier;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.ProducerFrontier")
            }

            fn visit_map<V>(self, mut map_: V) -> std::result::Result<ProducerFrontier, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut producer__ = None;
                let mut last_commit__ = None;
                let mut hinted_commit__ = None;
                let mut offset__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::Producer => {
                            if producer__.is_some() {
                                return Err(serde::de::Error::duplicate_field("producer"));
                            }
                            producer__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::LastCommit => {
                            if last_commit__.is_some() {
                                return Err(serde::de::Error::duplicate_field("lastCommit"));
                            }
                            last_commit__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::HintedCommit => {
                            if hinted_commit__.is_some() {
                                return Err(serde::de::Error::duplicate_field("hintedCommit"));
                            }
                            hinted_commit__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Offset => {
                            if offset__.is_some() {
                                return Err(serde::de::Error::duplicate_field("offset"));
                            }
                            offset__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(ProducerFrontier {
                    producer: producer__.unwrap_or_default(),
                    last_commit: last_commit__.unwrap_or_default(),
                    hinted_commit: hinted_commit__.unwrap_or_default(),
                    offset: offset__.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct("shuffle.ProducerFrontier", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for SessionRequest {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.open.is_some() {
            len += 1;
        }
        if self.resume_checkpoint.is_some() {
            len += 1;
        }
        if self.next_checkpoint.is_some() {
            len += 1;
        }
        if !self.chunk.is_empty() {
            len += 1;
        }
        if self.remaining != 0 {
            len += 1;
        }
        let mut struct_ser = serializer.serialize_struct("shuffle.SessionRequest", len)?;
        if let Some(v) = self.open.as_ref() {
            struct_ser.serialize_field("open", v)?;
        }
        if let Some(v) = self.resume_checkpoint.as_ref() {
            struct_ser.serialize_field("resumeCheckpoint", v)?;
        }
        if let Some(v) = self.next_checkpoint.as_ref() {
            struct_ser.serialize_field("nextCheckpoint", v)?;
        }
        if !self.chunk.is_empty() {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field(
                "chunk",
                pbjson::private::base64::encode(&self.chunk).as_str(),
            )?;
        }
        if self.remaining != 0 {
            struct_ser.serialize_field("remaining", &self.remaining)?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for SessionRequest {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[
            "open",
            "resume_checkpoint",
            "resumeCheckpoint",
            "next_checkpoint",
            "nextCheckpoint",
            "chunk",
            "remaining",
        ];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            Open,
            ResumeCheckpoint,
            NextCheckpoint,
            Chunk,
            Remaining,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "open" => Ok(GeneratedField::Open),
                            "resumeCheckpoint" | "resume_checkpoint" => {
                                Ok(GeneratedField::ResumeCheckpoint)
                            }
                            "nextCheckpoint" | "next_checkpoint" => {
                                Ok(GeneratedField::NextCheckpoint)
                            }
                            "chunk" => Ok(GeneratedField::Chunk),
                            "remaining" => Ok(GeneratedField::Remaining),
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = SessionRequest;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.SessionRequest")
            }

            fn visit_map<V>(self, mut map_: V) -> std::result::Result<SessionRequest, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut open__ = None;
                let mut resume_checkpoint__ = None;
                let mut next_checkpoint__ = None;
                let mut chunk__ = None;
                let mut remaining__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::Open => {
                            if open__.is_some() {
                                return Err(serde::de::Error::duplicate_field("open"));
                            }
                            open__ = map_.next_value()?;
                        }
                        GeneratedField::ResumeCheckpoint => {
                            if resume_checkpoint__.is_some() {
                                return Err(serde::de::Error::duplicate_field("resumeCheckpoint"));
                            }
                            resume_checkpoint__ = map_.next_value()?;
                        }
                        GeneratedField::NextCheckpoint => {
                            if next_checkpoint__.is_some() {
                                return Err(serde::de::Error::duplicate_field("nextCheckpoint"));
                            }
                            next_checkpoint__ = map_.next_value()?;
                        }
                        GeneratedField::Chunk => {
                            if chunk__.is_some() {
                                return Err(serde::de::Error::duplicate_field("chunk"));
                            }
                            chunk__ = Some(
                                map_.next_value::<::pbjson::private::BytesDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Remaining => {
                            if remaining__.is_some() {
                                return Err(serde::de::Error::duplicate_field("remaining"));
                            }
                            remaining__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(SessionRequest {
                    open: open__,
                    resume_checkpoint: resume_checkpoint__,
                    next_checkpoint: next_checkpoint__,
                    chunk: chunk__.unwrap_or_default(),
                    remaining: remaining__.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct("shuffle.SessionRequest", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for session_request::NextCheckpoint {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let len = 0;
        let struct_ser =
            serializer.serialize_struct("shuffle.SessionRequest.NextCheckpoint", len)?;
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for session_request::NextCheckpoint {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        Ok(GeneratedField::__SkipField__)
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = session_request::NextCheckpoint;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.SessionRequest.NextCheckpoint")
            }

            fn visit_map<V>(
                self,
                mut map_: V,
            ) -> std::result::Result<session_request::NextCheckpoint, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                while map_.next_key::<GeneratedField>()?.is_some() {
                    let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                }
                Ok(session_request::NextCheckpoint {})
            }
        }
        deserializer.deserialize_struct(
            "shuffle.SessionRequest.NextCheckpoint",
            FIELDS,
            GeneratedVisitor,
        )
    }
}
impl serde::Serialize for session_request::Open {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.task.is_some() {
            len += 1;
        }
        if !self.shards.is_empty() {
            len += 1;
        }
        let mut struct_ser = serializer.serialize_struct("shuffle.SessionRequest.Open", len)?;
        if let Some(v) = self.task.as_ref() {
            struct_ser.serialize_field("task", v)?;
        }
        if !self.shards.is_empty() {
            struct_ser.serialize_field("shards", &self.shards)?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for session_request::Open {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &["task", "shards"];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            Task,
            Shards,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "task" => Ok(GeneratedField::Task),
                            "shards" => Ok(GeneratedField::Shards),
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = session_request::Open;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.SessionRequest.Open")
            }

            fn visit_map<V>(
                self,
                mut map_: V,
            ) -> std::result::Result<session_request::Open, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut task__ = None;
                let mut shards__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::Task => {
                            if task__.is_some() {
                                return Err(serde::de::Error::duplicate_field("task"));
                            }
                            task__ = map_.next_value()?;
                        }
                        GeneratedField::Shards => {
                            if shards__.is_some() {
                                return Err(serde::de::Error::duplicate_field("shards"));
                            }
                            shards__ = Some(map_.next_value()?);
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(session_request::Open {
                    task: task__,
                    shards: shards__.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct("shuffle.SessionRequest.Open", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for SessionResponse {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.opened.is_some() {
            len += 1;
        }
        if self.next_checkpoint.is_some() {
            len += 1;
        }
        if !self.chunk.is_empty() {
            len += 1;
        }
        if self.remaining != 0 {
            len += 1;
        }
        let mut struct_ser = serializer.serialize_struct("shuffle.SessionResponse", len)?;
        if let Some(v) = self.opened.as_ref() {
            struct_ser.serialize_field("opened", v)?;
        }
        if let Some(v) = self.next_checkpoint.as_ref() {
            struct_ser.serialize_field("nextCheckpoint", v)?;
        }
        if !self.chunk.is_empty() {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field(
                "chunk",
                pbjson::private::base64::encode(&self.chunk).as_str(),
            )?;
        }
        if self.remaining != 0 {
            struct_ser.serialize_field("remaining", &self.remaining)?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for SessionResponse {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[
            "opened",
            "next_checkpoint",
            "nextCheckpoint",
            "chunk",
            "remaining",
        ];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            Opened,
            NextCheckpoint,
            Chunk,
            Remaining,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "opened" => Ok(GeneratedField::Opened),
                            "nextCheckpoint" | "next_checkpoint" => {
                                Ok(GeneratedField::NextCheckpoint)
                            }
                            "chunk" => Ok(GeneratedField::Chunk),
                            "remaining" => Ok(GeneratedField::Remaining),
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = SessionResponse;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.SessionResponse")
            }

            fn visit_map<V>(self, mut map_: V) -> std::result::Result<SessionResponse, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut opened__ = None;
                let mut next_checkpoint__ = None;
                let mut chunk__ = None;
                let mut remaining__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::Opened => {
                            if opened__.is_some() {
                                return Err(serde::de::Error::duplicate_field("opened"));
                            }
                            opened__ = map_.next_value()?;
                        }
                        GeneratedField::NextCheckpoint => {
                            if next_checkpoint__.is_some() {
                                return Err(serde::de::Error::duplicate_field("nextCheckpoint"));
                            }
                            next_checkpoint__ = map_.next_value()?;
                        }
                        GeneratedField::Chunk => {
                            if chunk__.is_some() {
                                return Err(serde::de::Error::duplicate_field("chunk"));
                            }
                            chunk__ = Some(
                                map_.next_value::<::pbjson::private::BytesDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Remaining => {
                            if remaining__.is_some() {
                                return Err(serde::de::Error::duplicate_field("remaining"));
                            }
                            remaining__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(SessionResponse {
                    opened: opened__,
                    next_checkpoint: next_checkpoint__,
                    chunk: chunk__.unwrap_or_default(),
                    remaining: remaining__.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct("shuffle.SessionResponse", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for session_response::Opened {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let len = 0;
        let struct_ser = serializer.serialize_struct("shuffle.SessionResponse.Opened", len)?;
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for session_response::Opened {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        Ok(GeneratedField::__SkipField__)
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = session_response::Opened;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.SessionResponse.Opened")
            }

            fn visit_map<V>(
                self,
                mut map_: V,
            ) -> std::result::Result<session_response::Opened, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                while map_.next_key::<GeneratedField>()?.is_some() {
                    let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                }
                Ok(session_response::Opened {})
            }
        }
        deserializer.deserialize_struct("shuffle.SessionResponse.Opened", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for Shard {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if !self.id.is_empty() {
            len += 1;
        }
        if self.range.is_some() {
            len += 1;
        }
        if !self.endpoint.is_empty() {
            len += 1;
        }
        if !self.directory.is_empty() {
            len += 1;
        }
        if self.shuffle_disk_limit_bytes != 0 {
            len += 1;
        }
        if self.target_txn_bytes != 0 {
            len += 1;
        }
        let mut struct_ser = serializer.serialize_struct("shuffle.Shard", len)?;
        if !self.id.is_empty() {
            struct_ser.serialize_field("id", &self.id)?;
        }
        if let Some(v) = self.range.as_ref() {
            struct_ser.serialize_field("range", v)?;
        }
        if !self.endpoint.is_empty() {
            struct_ser.serialize_field("endpoint", &self.endpoint)?;
        }
        if !self.directory.is_empty() {
            struct_ser.serialize_field("directory", &self.directory)?;
        }
        if self.shuffle_disk_limit_bytes != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field(
                "shuffleDiskLimitBytes",
                ToString::to_string(&self.shuffle_disk_limit_bytes).as_str(),
            )?;
        }
        if self.target_txn_bytes != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field(
                "targetTxnBytes",
                ToString::to_string(&self.target_txn_bytes).as_str(),
            )?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for Shard {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[
            "id",
            "range",
            "endpoint",
            "directory",
            "shuffle_disk_limit_bytes",
            "shuffleDiskLimitBytes",
            "target_txn_bytes",
            "targetTxnBytes",
        ];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            Id,
            Range,
            Endpoint,
            Directory,
            ShuffleDiskLimitBytes,
            TargetTxnBytes,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "id" => Ok(GeneratedField::Id),
                            "range" => Ok(GeneratedField::Range),
                            "endpoint" => Ok(GeneratedField::Endpoint),
                            "directory" => Ok(GeneratedField::Directory),
                            "shuffleDiskLimitBytes" | "shuffle_disk_limit_bytes" => {
                                Ok(GeneratedField::ShuffleDiskLimitBytes)
                            }
                            "targetTxnBytes" | "target_txn_bytes" => {
                                Ok(GeneratedField::TargetTxnBytes)
                            }
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = Shard;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.Shard")
            }

            fn visit_map<V>(self, mut map_: V) -> std::result::Result<Shard, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut id__ = None;
                let mut range__ = None;
                let mut endpoint__ = None;
                let mut directory__ = None;
                let mut shuffle_disk_limit_bytes__ = None;
                let mut target_txn_bytes__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::Id => {
                            if id__.is_some() {
                                return Err(serde::de::Error::duplicate_field("id"));
                            }
                            id__ = Some(map_.next_value()?);
                        }
                        GeneratedField::Range => {
                            if range__.is_some() {
                                return Err(serde::de::Error::duplicate_field("range"));
                            }
                            range__ = map_.next_value()?;
                        }
                        GeneratedField::Endpoint => {
                            if endpoint__.is_some() {
                                return Err(serde::de::Error::duplicate_field("endpoint"));
                            }
                            endpoint__ = Some(map_.next_value()?);
                        }
                        GeneratedField::Directory => {
                            if directory__.is_some() {
                                return Err(serde::de::Error::duplicate_field("directory"));
                            }
                            directory__ = Some(map_.next_value()?);
                        }
                        GeneratedField::ShuffleDiskLimitBytes => {
                            if shuffle_disk_limit_bytes__.is_some() {
                                return Err(serde::de::Error::duplicate_field(
                                    "shuffleDiskLimitBytes",
                                ));
                            }
                            shuffle_disk_limit_bytes__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::TargetTxnBytes => {
                            if target_txn_bytes__.is_some() {
                                return Err(serde::de::Error::duplicate_field("targetTxnBytes"));
                            }
                            target_txn_bytes__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(Shard {
                    id: id__.unwrap_or_default(),
                    range: range__,
                    endpoint: endpoint__.unwrap_or_default(),
                    directory: directory__.unwrap_or_default(),
                    shuffle_disk_limit_bytes: shuffle_disk_limit_bytes__.unwrap_or_default(),
                    target_txn_bytes: target_txn_bytes__.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct("shuffle.Shard", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for SliceRequest {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.open.is_some() {
            len += 1;
        }
        if self.start.is_some() {
            len += 1;
        }
        if self.start_read.is_some() {
            len += 1;
        }
        if self.progress.is_some() {
            len += 1;
        }
        if self.initial_reads_started.is_some() {
            len += 1;
        }
        if !self.chunk.is_empty() {
            len += 1;
        }
        if self.remaining != 0 {
            len += 1;
        }
        let mut struct_ser = serializer.serialize_struct("shuffle.SliceRequest", len)?;
        if let Some(v) = self.open.as_ref() {
            struct_ser.serialize_field("open", v)?;
        }
        if let Some(v) = self.start.as_ref() {
            struct_ser.serialize_field("start", v)?;
        }
        if let Some(v) = self.start_read.as_ref() {
            struct_ser.serialize_field("startRead", v)?;
        }
        if let Some(v) = self.progress.as_ref() {
            struct_ser.serialize_field("progress", v)?;
        }
        if let Some(v) = self.initial_reads_started.as_ref() {
            struct_ser.serialize_field("initialReadsStarted", v)?;
        }
        if !self.chunk.is_empty() {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field(
                "chunk",
                pbjson::private::base64::encode(&self.chunk).as_str(),
            )?;
        }
        if self.remaining != 0 {
            struct_ser.serialize_field("remaining", &self.remaining)?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for SliceRequest {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[
            "open",
            "start",
            "start_read",
            "startRead",
            "progress",
            "initial_reads_started",
            "initialReadsStarted",
            "chunk",
            "remaining",
        ];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            Open,
            Start,
            StartRead,
            Progress,
            InitialReadsStarted,
            Chunk,
            Remaining,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "open" => Ok(GeneratedField::Open),
                            "start" => Ok(GeneratedField::Start),
                            "startRead" | "start_read" => Ok(GeneratedField::StartRead),
                            "progress" => Ok(GeneratedField::Progress),
                            "initialReadsStarted" | "initial_reads_started" => {
                                Ok(GeneratedField::InitialReadsStarted)
                            }
                            "chunk" => Ok(GeneratedField::Chunk),
                            "remaining" => Ok(GeneratedField::Remaining),
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = SliceRequest;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.SliceRequest")
            }

            fn visit_map<V>(self, mut map_: V) -> std::result::Result<SliceRequest, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut open__ = None;
                let mut start__ = None;
                let mut start_read__ = None;
                let mut progress__ = None;
                let mut initial_reads_started__ = None;
                let mut chunk__ = None;
                let mut remaining__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::Open => {
                            if open__.is_some() {
                                return Err(serde::de::Error::duplicate_field("open"));
                            }
                            open__ = map_.next_value()?;
                        }
                        GeneratedField::Start => {
                            if start__.is_some() {
                                return Err(serde::de::Error::duplicate_field("start"));
                            }
                            start__ = map_.next_value()?;
                        }
                        GeneratedField::StartRead => {
                            if start_read__.is_some() {
                                return Err(serde::de::Error::duplicate_field("startRead"));
                            }
                            start_read__ = map_.next_value()?;
                        }
                        GeneratedField::Progress => {
                            if progress__.is_some() {
                                return Err(serde::de::Error::duplicate_field("progress"));
                            }
                            progress__ = map_.next_value()?;
                        }
                        GeneratedField::InitialReadsStarted => {
                            if initial_reads_started__.is_some() {
                                return Err(serde::de::Error::duplicate_field(
                                    "initialReadsStarted",
                                ));
                            }
                            initial_reads_started__ = map_.next_value()?;
                        }
                        GeneratedField::Chunk => {
                            if chunk__.is_some() {
                                return Err(serde::de::Error::duplicate_field("chunk"));
                            }
                            chunk__ = Some(
                                map_.next_value::<::pbjson::private::BytesDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Remaining => {
                            if remaining__.is_some() {
                                return Err(serde::de::Error::duplicate_field("remaining"));
                            }
                            remaining__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(SliceRequest {
                    open: open__,
                    start: start__,
                    start_read: start_read__,
                    progress: progress__,
                    initial_reads_started: initial_reads_started__,
                    chunk: chunk__.unwrap_or_default(),
                    remaining: remaining__.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct("shuffle.SliceRequest", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for slice_request::InitialReadsStarted {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let len = 0;
        let struct_ser =
            serializer.serialize_struct("shuffle.SliceRequest.InitialReadsStarted", len)?;
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for slice_request::InitialReadsStarted {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        Ok(GeneratedField::__SkipField__)
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = slice_request::InitialReadsStarted;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.SliceRequest.InitialReadsStarted")
            }

            fn visit_map<V>(
                self,
                mut map_: V,
            ) -> std::result::Result<slice_request::InitialReadsStarted, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                while map_.next_key::<GeneratedField>()?.is_some() {
                    let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                }
                Ok(slice_request::InitialReadsStarted {})
            }
        }
        deserializer.deserialize_struct(
            "shuffle.SliceRequest.InitialReadsStarted",
            FIELDS,
            GeneratedVisitor,
        )
    }
}
impl serde::Serialize for slice_request::Open {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.session_id != 0 {
            len += 1;
        }
        if self.task.is_some() {
            len += 1;
        }
        if !self.shards.is_empty() {
            len += 1;
        }
        if self.shard_index != 0 {
            len += 1;
        }
        if self.priority != 0 {
            len += 1;
        }
        let mut struct_ser = serializer.serialize_struct("shuffle.SliceRequest.Open", len)?;
        if self.session_id != 0 {
            struct_ser.serialize_field("sessionId", &self.session_id)?;
        }
        if let Some(v) = self.task.as_ref() {
            struct_ser.serialize_field("task", v)?;
        }
        if !self.shards.is_empty() {
            struct_ser.serialize_field("shards", &self.shards)?;
        }
        if self.shard_index != 0 {
            struct_ser.serialize_field("shardIndex", &self.shard_index)?;
        }
        if self.priority != 0 {
            struct_ser.serialize_field("priority", &self.priority)?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for slice_request::Open {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[
            "session_id",
            "sessionId",
            "task",
            "shards",
            "shard_index",
            "shardIndex",
            "priority",
        ];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            SessionId,
            Task,
            Shards,
            ShardIndex,
            Priority,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "sessionId" | "session_id" => Ok(GeneratedField::SessionId),
                            "task" => Ok(GeneratedField::Task),
                            "shards" => Ok(GeneratedField::Shards),
                            "shardIndex" | "shard_index" => Ok(GeneratedField::ShardIndex),
                            "priority" => Ok(GeneratedField::Priority),
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = slice_request::Open;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.SliceRequest.Open")
            }

            fn visit_map<V>(self, mut map_: V) -> std::result::Result<slice_request::Open, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut session_id__ = None;
                let mut task__ = None;
                let mut shards__ = None;
                let mut shard_index__ = None;
                let mut priority__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::SessionId => {
                            if session_id__.is_some() {
                                return Err(serde::de::Error::duplicate_field("sessionId"));
                            }
                            session_id__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Task => {
                            if task__.is_some() {
                                return Err(serde::de::Error::duplicate_field("task"));
                            }
                            task__ = map_.next_value()?;
                        }
                        GeneratedField::Shards => {
                            if shards__.is_some() {
                                return Err(serde::de::Error::duplicate_field("shards"));
                            }
                            shards__ = Some(map_.next_value()?);
                        }
                        GeneratedField::ShardIndex => {
                            if shard_index__.is_some() {
                                return Err(serde::de::Error::duplicate_field("shardIndex"));
                            }
                            shard_index__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Priority => {
                            if priority__.is_some() {
                                return Err(serde::de::Error::duplicate_field("priority"));
                            }
                            priority__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(slice_request::Open {
                    session_id: session_id__.unwrap_or_default(),
                    task: task__,
                    shards: shards__.unwrap_or_default(),
                    shard_index: shard_index__.unwrap_or_default(),
                    priority: priority__.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct("shuffle.SliceRequest.Open", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for slice_request::Progress {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let len = 0;
        let struct_ser = serializer.serialize_struct("shuffle.SliceRequest.Progress", len)?;
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for slice_request::Progress {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        Ok(GeneratedField::__SkipField__)
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = slice_request::Progress;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.SliceRequest.Progress")
            }

            fn visit_map<V>(
                self,
                mut map_: V,
            ) -> std::result::Result<slice_request::Progress, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                while map_.next_key::<GeneratedField>()?.is_some() {
                    let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                }
                Ok(slice_request::Progress {})
            }
        }
        deserializer.deserialize_struct("shuffle.SliceRequest.Progress", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for slice_request::Start {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let len = 0;
        let struct_ser = serializer.serialize_struct("shuffle.SliceRequest.Start", len)?;
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for slice_request::Start {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        Ok(GeneratedField::__SkipField__)
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = slice_request::Start;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.SliceRequest.Start")
            }

            fn visit_map<V>(
                self,
                mut map_: V,
            ) -> std::result::Result<slice_request::Start, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                while map_.next_key::<GeneratedField>()?.is_some() {
                    let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                }
                Ok(slice_request::Start {})
            }
        }
        deserializer.deserialize_struct("shuffle.SliceRequest.Start", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for slice_request::StartRead {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.binding != 0 {
            len += 1;
        }
        if self.spec.is_some() {
            len += 1;
        }
        if self.create_revision != 0 {
            len += 1;
        }
        if self.mod_revision != 0 {
            len += 1;
        }
        if self.route.is_some() {
            len += 1;
        }
        if !self.checkpoint.is_empty() {
            len += 1;
        }
        let mut struct_ser = serializer.serialize_struct("shuffle.SliceRequest.StartRead", len)?;
        if self.binding != 0 {
            struct_ser.serialize_field("binding", &self.binding)?;
        }
        if let Some(v) = self.spec.as_ref() {
            struct_ser.serialize_field("spec", v)?;
        }
        if self.create_revision != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field(
                "createRevision",
                ToString::to_string(&self.create_revision).as_str(),
            )?;
        }
        if self.mod_revision != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field(
                "modRevision",
                ToString::to_string(&self.mod_revision).as_str(),
            )?;
        }
        if let Some(v) = self.route.as_ref() {
            struct_ser.serialize_field("route", v)?;
        }
        if !self.checkpoint.is_empty() {
            struct_ser.serialize_field("checkpoint", &self.checkpoint)?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for slice_request::StartRead {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[
            "binding",
            "spec",
            "create_revision",
            "createRevision",
            "mod_revision",
            "modRevision",
            "route",
            "checkpoint",
        ];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            Binding,
            Spec,
            CreateRevision,
            ModRevision,
            Route,
            Checkpoint,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "binding" => Ok(GeneratedField::Binding),
                            "spec" => Ok(GeneratedField::Spec),
                            "createRevision" | "create_revision" => {
                                Ok(GeneratedField::CreateRevision)
                            }
                            "modRevision" | "mod_revision" => Ok(GeneratedField::ModRevision),
                            "route" => Ok(GeneratedField::Route),
                            "checkpoint" => Ok(GeneratedField::Checkpoint),
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = slice_request::StartRead;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.SliceRequest.StartRead")
            }

            fn visit_map<V>(
                self,
                mut map_: V,
            ) -> std::result::Result<slice_request::StartRead, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut binding__ = None;
                let mut spec__ = None;
                let mut create_revision__ = None;
                let mut mod_revision__ = None;
                let mut route__ = None;
                let mut checkpoint__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::Binding => {
                            if binding__.is_some() {
                                return Err(serde::de::Error::duplicate_field("binding"));
                            }
                            binding__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Spec => {
                            if spec__.is_some() {
                                return Err(serde::de::Error::duplicate_field("spec"));
                            }
                            spec__ = map_.next_value()?;
                        }
                        GeneratedField::CreateRevision => {
                            if create_revision__.is_some() {
                                return Err(serde::de::Error::duplicate_field("createRevision"));
                            }
                            create_revision__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::ModRevision => {
                            if mod_revision__.is_some() {
                                return Err(serde::de::Error::duplicate_field("modRevision"));
                            }
                            mod_revision__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Route => {
                            if route__.is_some() {
                                return Err(serde::de::Error::duplicate_field("route"));
                            }
                            route__ = map_.next_value()?;
                        }
                        GeneratedField::Checkpoint => {
                            if checkpoint__.is_some() {
                                return Err(serde::de::Error::duplicate_field("checkpoint"));
                            }
                            checkpoint__ = Some(map_.next_value()?);
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(slice_request::StartRead {
                    binding: binding__.unwrap_or_default(),
                    spec: spec__,
                    create_revision: create_revision__.unwrap_or_default(),
                    mod_revision: mod_revision__.unwrap_or_default(),
                    route: route__,
                    checkpoint: checkpoint__.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct("shuffle.SliceRequest.StartRead", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for SliceResponse {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.opened.is_some() {
            len += 1;
        }
        if self.listing_added.is_some() {
            len += 1;
        }
        if self.progressed.is_some() {
            len += 1;
        }
        if self.listing_snapshot_complete.is_some() {
            len += 1;
        }
        if !self.chunk.is_empty() {
            len += 1;
        }
        if self.remaining != 0 {
            len += 1;
        }
        let mut struct_ser = serializer.serialize_struct("shuffle.SliceResponse", len)?;
        if let Some(v) = self.opened.as_ref() {
            struct_ser.serialize_field("opened", v)?;
        }
        if let Some(v) = self.listing_added.as_ref() {
            struct_ser.serialize_field("listingAdded", v)?;
        }
        if let Some(v) = self.progressed.as_ref() {
            struct_ser.serialize_field("progressed", v)?;
        }
        if let Some(v) = self.listing_snapshot_complete.as_ref() {
            struct_ser.serialize_field("listingSnapshotComplete", v)?;
        }
        if !self.chunk.is_empty() {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field(
                "chunk",
                pbjson::private::base64::encode(&self.chunk).as_str(),
            )?;
        }
        if self.remaining != 0 {
            struct_ser.serialize_field("remaining", &self.remaining)?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for SliceResponse {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[
            "opened",
            "listing_added",
            "listingAdded",
            "progressed",
            "listing_snapshot_complete",
            "listingSnapshotComplete",
            "chunk",
            "remaining",
        ];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            Opened,
            ListingAdded,
            Progressed,
            ListingSnapshotComplete,
            Chunk,
            Remaining,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "opened" => Ok(GeneratedField::Opened),
                            "listingAdded" | "listing_added" => Ok(GeneratedField::ListingAdded),
                            "progressed" => Ok(GeneratedField::Progressed),
                            "listingSnapshotComplete" | "listing_snapshot_complete" => {
                                Ok(GeneratedField::ListingSnapshotComplete)
                            }
                            "chunk" => Ok(GeneratedField::Chunk),
                            "remaining" => Ok(GeneratedField::Remaining),
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = SliceResponse;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.SliceResponse")
            }

            fn visit_map<V>(self, mut map_: V) -> std::result::Result<SliceResponse, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut opened__ = None;
                let mut listing_added__ = None;
                let mut progressed__ = None;
                let mut listing_snapshot_complete__ = None;
                let mut chunk__ = None;
                let mut remaining__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::Opened => {
                            if opened__.is_some() {
                                return Err(serde::de::Error::duplicate_field("opened"));
                            }
                            opened__ = map_.next_value()?;
                        }
                        GeneratedField::ListingAdded => {
                            if listing_added__.is_some() {
                                return Err(serde::de::Error::duplicate_field("listingAdded"));
                            }
                            listing_added__ = map_.next_value()?;
                        }
                        GeneratedField::Progressed => {
                            if progressed__.is_some() {
                                return Err(serde::de::Error::duplicate_field("progressed"));
                            }
                            progressed__ = map_.next_value()?;
                        }
                        GeneratedField::ListingSnapshotComplete => {
                            if listing_snapshot_complete__.is_some() {
                                return Err(serde::de::Error::duplicate_field(
                                    "listingSnapshotComplete",
                                ));
                            }
                            listing_snapshot_complete__ = map_.next_value()?;
                        }
                        GeneratedField::Chunk => {
                            if chunk__.is_some() {
                                return Err(serde::de::Error::duplicate_field("chunk"));
                            }
                            chunk__ = Some(
                                map_.next_value::<::pbjson::private::BytesDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Remaining => {
                            if remaining__.is_some() {
                                return Err(serde::de::Error::duplicate_field("remaining"));
                            }
                            remaining__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(SliceResponse {
                    opened: opened__,
                    listing_added: listing_added__,
                    progressed: progressed__,
                    listing_snapshot_complete: listing_snapshot_complete__,
                    chunk: chunk__.unwrap_or_default(),
                    remaining: remaining__.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct("shuffle.SliceResponse", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for slice_response::ListingAdded {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.binding != 0 {
            len += 1;
        }
        if self.spec.is_some() {
            len += 1;
        }
        if self.create_revision != 0 {
            len += 1;
        }
        if self.mod_revision != 0 {
            len += 1;
        }
        if self.route.is_some() {
            len += 1;
        }
        let mut struct_ser =
            serializer.serialize_struct("shuffle.SliceResponse.ListingAdded", len)?;
        if self.binding != 0 {
            struct_ser.serialize_field("binding", &self.binding)?;
        }
        if let Some(v) = self.spec.as_ref() {
            struct_ser.serialize_field("spec", v)?;
        }
        if self.create_revision != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field(
                "createRevision",
                ToString::to_string(&self.create_revision).as_str(),
            )?;
        }
        if self.mod_revision != 0 {
            #[allow(clippy::needless_borrow)]
            #[allow(clippy::needless_borrows_for_generic_args)]
            struct_ser.serialize_field(
                "modRevision",
                ToString::to_string(&self.mod_revision).as_str(),
            )?;
        }
        if let Some(v) = self.route.as_ref() {
            struct_ser.serialize_field("route", v)?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for slice_response::ListingAdded {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[
            "binding",
            "spec",
            "create_revision",
            "createRevision",
            "mod_revision",
            "modRevision",
            "route",
        ];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            Binding,
            Spec,
            CreateRevision,
            ModRevision,
            Route,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "binding" => Ok(GeneratedField::Binding),
                            "spec" => Ok(GeneratedField::Spec),
                            "createRevision" | "create_revision" => {
                                Ok(GeneratedField::CreateRevision)
                            }
                            "modRevision" | "mod_revision" => Ok(GeneratedField::ModRevision),
                            "route" => Ok(GeneratedField::Route),
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = slice_response::ListingAdded;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.SliceResponse.ListingAdded")
            }

            fn visit_map<V>(
                self,
                mut map_: V,
            ) -> std::result::Result<slice_response::ListingAdded, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut binding__ = None;
                let mut spec__ = None;
                let mut create_revision__ = None;
                let mut mod_revision__ = None;
                let mut route__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::Binding => {
                            if binding__.is_some() {
                                return Err(serde::de::Error::duplicate_field("binding"));
                            }
                            binding__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Spec => {
                            if spec__.is_some() {
                                return Err(serde::de::Error::duplicate_field("spec"));
                            }
                            spec__ = map_.next_value()?;
                        }
                        GeneratedField::CreateRevision => {
                            if create_revision__.is_some() {
                                return Err(serde::de::Error::duplicate_field("createRevision"));
                            }
                            create_revision__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::ModRevision => {
                            if mod_revision__.is_some() {
                                return Err(serde::de::Error::duplicate_field("modRevision"));
                            }
                            mod_revision__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::Route => {
                            if route__.is_some() {
                                return Err(serde::de::Error::duplicate_field("route"));
                            }
                            route__ = map_.next_value()?;
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(slice_response::ListingAdded {
                    binding: binding__.unwrap_or_default(),
                    spec: spec__,
                    create_revision: create_revision__.unwrap_or_default(),
                    mod_revision: mod_revision__.unwrap_or_default(),
                    route: route__,
                })
            }
        }
        deserializer.deserialize_struct(
            "shuffle.SliceResponse.ListingAdded",
            FIELDS,
            GeneratedVisitor,
        )
    }
}
impl serde::Serialize for slice_response::ListingSnapshotComplete {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.binding != 0 {
            len += 1;
        }
        let mut struct_ser =
            serializer.serialize_struct("shuffle.SliceResponse.ListingSnapshotComplete", len)?;
        if self.binding != 0 {
            struct_ser.serialize_field("binding", &self.binding)?;
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for slice_response::ListingSnapshotComplete {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &["binding"];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            Binding,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "binding" => Ok(GeneratedField::Binding),
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = slice_response::ListingSnapshotComplete;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.SliceResponse.ListingSnapshotComplete")
            }

            fn visit_map<V>(
                self,
                mut map_: V,
            ) -> std::result::Result<slice_response::ListingSnapshotComplete, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut binding__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::Binding => {
                            if binding__.is_some() {
                                return Err(serde::de::Error::duplicate_field("binding"));
                            }
                            binding__ = Some(
                                map_.next_value::<::pbjson::private::NumberDeserialize<_>>()?
                                    .0,
                            );
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(slice_response::ListingSnapshotComplete {
                    binding: binding__.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct(
            "shuffle.SliceResponse.ListingSnapshotComplete",
            FIELDS,
            GeneratedVisitor,
        )
    }
}
impl serde::Serialize for slice_response::Opened {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let len = 0;
        let struct_ser = serializer.serialize_struct("shuffle.SliceResponse.Opened", len)?;
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for slice_response::Opened {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        Ok(GeneratedField::__SkipField__)
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = slice_response::Opened;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.SliceResponse.Opened")
            }

            fn visit_map<V>(
                self,
                mut map_: V,
            ) -> std::result::Result<slice_response::Opened, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                while map_.next_key::<GeneratedField>()?.is_some() {
                    let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                }
                Ok(slice_response::Opened {})
            }
        }
        deserializer.deserialize_struct("shuffle.SliceResponse.Opened", FIELDS, GeneratedVisitor)
    }
}
impl serde::Serialize for Task {
    #[allow(deprecated)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut len = 0;
        if self.task.is_some() {
            len += 1;
        }
        let mut struct_ser = serializer.serialize_struct("shuffle.Task", len)?;
        if let Some(v) = self.task.as_ref() {
            match v {
                task::Task::CollectionPartitions(v) => {
                    struct_ser.serialize_field("collectionPartitions", v)?;
                }
                task::Task::Derivation(v) => {
                    struct_ser.serialize_field("derivation", v)?;
                }
                task::Task::Materialization(v) => {
                    struct_ser.serialize_field("materialization", v)?;
                }
            }
        }
        struct_ser.end()
    }
}
impl<'de> serde::Deserialize<'de> for Task {
    #[allow(deprecated)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        const FIELDS: &[&str] = &[
            "collection_partitions",
            "collectionPartitions",
            "derivation",
            "materialization",
        ];

        #[allow(clippy::enum_variant_names)]
        enum GeneratedField {
            CollectionPartitions,
            Derivation,
            Materialization,
            __SkipField__,
        }
        impl<'de> serde::Deserialize<'de> for GeneratedField {
            fn deserialize<D>(deserializer: D) -> std::result::Result<GeneratedField, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                struct GeneratedVisitor;

                impl serde::de::Visitor<'_> for GeneratedVisitor {
                    type Value = GeneratedField;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        write!(formatter, "expected one of: {:?}", &FIELDS)
                    }

                    #[allow(unused_variables)]
                    fn visit_str<E>(self, value: &str) -> std::result::Result<GeneratedField, E>
                    where
                        E: serde::de::Error,
                    {
                        match value {
                            "collectionPartitions" | "collection_partitions" => {
                                Ok(GeneratedField::CollectionPartitions)
                            }
                            "derivation" => Ok(GeneratedField::Derivation),
                            "materialization" => Ok(GeneratedField::Materialization),
                            _ => Ok(GeneratedField::__SkipField__),
                        }
                    }
                }
                deserializer.deserialize_identifier(GeneratedVisitor)
            }
        }
        struct GeneratedVisitor;
        impl<'de> serde::de::Visitor<'de> for GeneratedVisitor {
            type Value = Task;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("struct shuffle.Task")
            }

            fn visit_map<V>(self, mut map_: V) -> std::result::Result<Task, V::Error>
            where
                V: serde::de::MapAccess<'de>,
            {
                let mut task__ = None;
                while let Some(k) = map_.next_key()? {
                    match k {
                        GeneratedField::CollectionPartitions => {
                            if task__.is_some() {
                                return Err(serde::de::Error::duplicate_field(
                                    "collectionPartitions",
                                ));
                            }
                            task__ = map_
                                .next_value::<::std::option::Option<_>>()?
                                .map(task::Task::CollectionPartitions);
                        }
                        GeneratedField::Derivation => {
                            if task__.is_some() {
                                return Err(serde::de::Error::duplicate_field("derivation"));
                            }
                            task__ = map_
                                .next_value::<::std::option::Option<_>>()?
                                .map(task::Task::Derivation);
                        }
                        GeneratedField::Materialization => {
                            if task__.is_some() {
                                return Err(serde::de::Error::duplicate_field("materialization"));
                            }
                            task__ = map_
                                .next_value::<::std::option::Option<_>>()?
                                .map(task::Task::Materialization);
                        }
                        GeneratedField::__SkipField__ => {
                            let _ = map_.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(Task { task: task__ })
            }
        }
        deserializer.deserialize_struct("shuffle.Task", FIELDS, GeneratedVisitor)
    }
}
