use super::{
    FLAG_ANNOTATED, FLAG_APPLIED, FLAG_INVALID, FLAG_VALID_ANY_OF, FLAG_VALID_IF_ELSE,
    FLAG_VALID_IF_THEN, FLAG_VALID_ONE_OF, Frame, FrameSpeculative, KIND_ANNOTATION,
    KIND_ANY_OR_ONE_OF, KIND_CONTAINER, KIND_IN_PLACE, KIND_ITEMS, KIND_NODE, KIND_NUMBER,
    KIND_PROPERTIES, KIND_PROPERTY_NAMES, KIND_STRING, KIND_UNEVALUATED, Outcome, ScopedOutcome,
    Validation,
};
use crate::{
    AsNode, Node,
    node::{Field, Fields},
    number,
    schema::{self, Annotation, Keyword, Schema, types},
};
use bitvec::{order::Lsb0, view::BitView};
use std::cmp::Ordering;

impl<'s, 'v, A, F> Validation<'s, 'v, A, F>
where
    A: Annotation,
    F: for<'o> Fn(Outcome<'o, A>) -> Option<Outcome<'o, A>>,
{
    #[inline(never)]
    pub fn walk<'n, N: AsNode>(&mut self, child_index: usize, node: &'n N) {
        let my_tape_index = self.next_tape_index;
        self.next_tape_index += 1; // Consume this node.

        let (node, node_type) = match node.as_node() {
            node @ Node::Array(items) => {
                for (child_index, item) in items.iter().enumerate() {
                    if self.wind_item(child_index, item) {
                        self.walk(child_index, item);
                    } else {
                        self.next_tape_index += item.tape_length(); // Skip child.
                    }
                }
                self.visit_array(items, my_tape_index);
                (node, types::ARRAY)
            }
            node @ Node::Object(fields) => {
                let mut iter = fields.iter().enumerate().peekable();
                while let Some((child_index, field)) = iter.next() {
                    let property = field.property();
                    let next_property = iter.peek().map(|(_, f)| f.property());

                    if self.wind_property_name() {
                        self.walk_property_name::<N>(child_index, property);
                    }

                    if self.wind_property(property, field.value(), next_property) {
                        self.walk(child_index, field.value());
                    } else {
                        self.next_tape_index += field.value().tape_length(); // Skip child.
                    }
                }
                self.visit_object::<N>(fields, my_tape_index);
                (node, types::OBJECT)
            }
            node @ Node::Bool(_) => (node, types::BOOLEAN),
            node @ Node::Bytes(_) => (node, types::INVALID),
            node @ Node::PosInt(n) => {
                self.visit_number(n, my_tape_index);
                (node, types::INTEGER)
            }
            node @ Node::NegInt(n) => {
                self.visit_number(n, my_tape_index);
                (node, types::INTEGER)
            }
            node @ Node::Float(f) => {
                self.visit_number(f, my_tape_index);
                (
                    node,
                    if f.fract() == 0.0 {
                        types::INTEGER
                    } else {
                        types::FRACTIONAL
                    },
                )
            }
            node @ Node::Null => (node, types::NULL),
            node @ Node::String(val) => {
                self.visit_string(val, my_tape_index);
                (node, types::STRING)
            }
        };
        self.visit_node(node, node_type, my_tape_index);

        // The caller unwinds the root after all children have left the stack.
        let active = self.active.pop().unwrap() as usize;
        if active == 0 {
            return;
        }
        while self.stack.len() != active {
            self.unwind_frame(child_index, my_tape_index);
        }
    }

    #[inline(never)]
    fn walk_property_name<'n, N: AsNode>(&mut self, child_index: usize, property: &str) {
        self.visit_string(property, self.next_tape_index);
        self.visit_node(
            Node::<N>::String(property),
            types::STRING,
            self.next_tape_index,
        );

        // Unwind all active frames for this `property`.
        let active = self.active.pop().unwrap() as usize;
        while self.stack.len() != active {
            self.unwind_frame(child_index, self.next_tape_index);
        }
    }

    #[inline]
    fn wind_item<'n, N: AsNode>(&mut self, child_index: usize, node: &'n N) -> bool {
        let active = *self.active.last().unwrap() as usize..self.stack.len();

        for frame in active.start..active.end {
            if self.stack[frame].kinds & KIND_ITEMS == 0 {
                continue;
            }
            let mut matched = false;

            for kw in self.stack[frame].keywords {
                // Property applications have preference rules (which keywords are sorted by).
                // C.f. https://json-schema.org/draft/2019-09/json-schema-core.html#rfc.section.9.3.2
                match kw {
                    Keyword::PrefixItems { prefix_items } => {
                        if let Some(schema) = prefix_items.get(child_index) {
                            self.wind_frame(frame, Some(kw), schema, false, node);
                            matched = true;
                        }
                    }
                    Keyword::Items { items } => {
                        if !matched {
                            self.wind_frame(frame, Some(kw), items, false, node);
                            matched = true;
                        }
                    }
                    Keyword::Contains { contains } => {
                        self.wind_frame(frame, Some(kw), contains, false, node);
                    }
                    Keyword::UnevaluatedItems { unevaluated_items } => {
                        if !matched {
                            self.wind_frame(frame, Some(kw), unevaluated_items, false, node);
                        }
                    }
                    _ => (),
                }
            }
        }

        if self.stack.len() != active.end {
            self.active.push(active.end as u32);
            true
        } else {
            false
        }
    }

    #[inline]
    fn wind_property_name(&mut self) -> bool {
        let active = *self.active.last().unwrap() as usize..self.stack.len();

        for frame in active.start..active.end {
            if self.stack[frame].kinds & KIND_PROPERTY_NAMES == 0 {
                continue;
            }
            for kw in self.stack[frame].keywords {
                if let Keyword::PropertyNames { property_names } = &kw {
                    self.wind_frame(
                        frame,
                        Some(kw),
                        property_names,
                        false,
                        // Use of a placeholder Null is okay because `node` is
                        // matched against Object or Array types only
                        // (for "unevaluated*" and "dependentSchemas").
                        &serde_json::Value::Null,
                    );
                }
            }
        }

        if self.stack.len() != active.end {
            self.active.push(active.end as u32);
            true
        } else {
            false
        }
    }

    #[inline]
    fn wind_property<'n, N: AsNode>(
        &mut self,
        property: &str,
        node: &'n N,
        next_property: Option<&str>,
    ) -> bool {
        let active = *self.active.last().unwrap() as usize..self.stack.len();

        for frame in active.start..active.end {
            if self.stack[frame].kinds & KIND_PROPERTIES == 0 {
                continue;
            }
            let mut matched = false;

            for kw in self.stack[frame].keywords {
                // Property applications have preference rules (which keywords are sorted by).
                // C.f. https://json-schema.org/draft/2019-09/json-schema-core.html#rfc.section.9.3.2
                match kw {
                    Keyword::Properties { properties } => {
                        let me = &mut self.stack[frame];

                        while let Some((next, schema)) = properties.get(me.counter as usize) {
                            match next[1..].cmp(property) {
                                Ordering::Less => {
                                    me.counter += 1;
                                    if next.as_bytes()[0] != b'?' {
                                        let outcome = Outcome::MissingRequiredProperty(next);
                                        invalidate(&self.filter, me, outcome, self.next_tape_index);
                                    }
                                }
                                Ordering::Equal => {
                                    // Only advance counter if this is the last occurrence
                                    // of this property. This allows duplicate properties to
                                    // all match against the same schema.
                                    if next_property != Some(property) {
                                        me.counter += 1;
                                    }
                                    if next.as_bytes()[0] == b'+' {
                                        // `property` appeared in a "required" keyword but not "properties".
                                        // It's schema is a placeholder and it's not evaluated with respect
                                        // to "unevaluatedProperties". See build_object_keywords().
                                    } else {
                                        self.wind_frame(frame, Some(kw), schema, false, node);
                                        matched = true;
                                    }
                                    break;
                                }
                                Ordering::Greater => {
                                    break;
                                }
                            }
                        }
                    }
                    Keyword::PatternProperties { pattern_properties } => {
                        for (pattern, schema) in &**pattern_properties {
                            if pattern.is_match(property) {
                                self.wind_frame(frame, Some(kw), schema, false, node);
                                matched = true;
                            }
                        }
                    }
                    Keyword::AdditionalProperties {
                        additional_properties,
                    } => {
                        if !matched {
                            self.wind_frame(frame, Some(kw), additional_properties, false, node);
                            matched = true;
                        }
                    }
                    Keyword::UnevaluatedProperties {
                        unevaluated_properties,
                    } => {
                        if !matched {
                            self.wind_frame(frame, Some(kw), unevaluated_properties, false, node);
                        }
                    }
                    _ => (),
                }
            }
        }

        if self.stack.len() != active.end {
            self.active.push(active.end as u32);
            true
        } else {
            false
        }
    }

    #[inline(never)]
    pub fn wind_frame<'n, N: AsNode>(
        &mut self,
        parent_frame: usize,
        parent_keyword: Option<&'s Keyword<A>>,
        schema: &'s Schema<A>,
        in_place: bool,
        node: &'n N,
    ) {
        let frame = self.stack.len();
        let keywords = &*schema.keywords;
        let kinds = keywords
            .iter()
            .fold(0, |kinds, kw| kinds | keyword_kinds(kw));

        // Ensure we have capacity for another Frame.
        if self.stack.len() == self.stack.capacity() {
            self.stack.reserve(1);
        }

        // At depths beyond this we risk stack overflows in debug builds,
        // observed at ~834 frames, with release supporting ~8k.
        // Allow 511 simultaneous schema applications, counting the root.
        if frame >= 511 {
            invalidate(
                &self.filter,
                &mut self.stack[parent_frame],
                Outcome::RecursionDepthExceeded,
                self.next_tape_index,
            );
            return;
        }

        // Construct the new Frame in-place. This was an observed hot-spot during
        // profiling. It's likely that the capacity / reserve check above is
        // enough to convince the compiler to build in-place, but we use unsafe
        // to make this explicit.
        self.stack.spare_capacity_mut()[0].write(Frame {
            parent_frame: parent_frame as u16,
            parent_keyword,
            keywords,
            flags: ((kinds & KIND_ANNOTATION) >> 8) as u8,
            kinds: kinds as u8,
            outcomes: Vec::new(),
            counter: 0,
            speculative: None,
        });
        unsafe {
            self.stack.set_len(frame + 1);
        }

        // Determine whether this Frame requires a FrameSpeculative add-on:
        //
        // * If this Frame has an active unevaluatedItems/Properties then it
        //   must track both evaluated children and speculative evaluations of
        //   the unevaluated keyword's schema.
        // * Or, if this Frame is an in-place application (e.g. $ref) of a
        //   parent that tracks evaluated children, then it too must track
        //   evaluated children (but does not track speculative validations).
        if kinds & KIND_UNEVALUATED != 0 {
            for kw in keywords {
                let len = match (kw, node.as_node()) {
                    (Keyword::UnevaluatedItems { .. }, Node::Array(items)) => items.len(),
                    (Keyword::UnevaluatedProperties { .. }, Node::Object(fields)) => fields.len(),
                    _ => continue,
                };
                let words = len.div_ceil(32);
                self.stack[frame].speculative = Some(Box::new(FrameSpeculative {
                    evaluated: vec![0u32; words].into(),
                    invalid_unevaluated: Some(vec![0u32; words].into()),
                    outcomes_unevaluated: Vec::new(),
                }));
            }
        }
        if in_place {
            if let Some(parent) = self.stack[parent_frame].speculative.as_ref() {
                if self.stack[frame].speculative.is_none() {
                    self.stack[frame].speculative = Some(Box::new(FrameSpeculative {
                        evaluated: parent.evaluated.clone(),
                        invalid_unevaluated: None, // Not tracked by child.
                        outcomes_unevaluated: Vec::new(),
                    }));
                }
            }
        }

        if kinds & KIND_IN_PLACE == 0 {
            return;
        }
        for kw in keywords {
            match kw {
                Keyword::AllOf { all_of } => {
                    for all_of in &**all_of {
                        self.wind_frame(frame, Some(kw), all_of, true, node);
                    }
                }
                Keyword::AnyOf { any_of } => {
                    for any_of in &**any_of {
                        self.wind_frame(frame, Some(kw), any_of, true, node);
                    }
                }
                Keyword::DependentSchemas { dependent_schemas } => {
                    if let Node::Object(fields) = node.as_node() {
                        for (prop, schema) in &**dependent_schemas {
                            if fields.get(prop).is_some() {
                                self.wind_frame(frame, Some(kw), schema, true, node);
                            }
                        }
                    }
                }
                Keyword::DynamicRef { dynamic_ref } => {
                    let referent = resolve_dynamic_ref(dynamic_ref, frame, self.index, self.stack);
                    if let Some(referent) = referent {
                        self.wind_frame(frame, Some(kw), referent, true, node);
                    } else {
                        invalidate(
                            &self.filter,
                            &mut self.stack[frame],
                            Outcome::ReferenceNotFound(dynamic_ref),
                            self.next_tape_index,
                        );
                    }
                }
                Keyword::Else { r#else } => self.wind_frame(frame, Some(kw), r#else, true, node),
                Keyword::If { r#if } => self.wind_frame(frame, Some(kw), r#if, true, node),
                Keyword::Not { r#not } => self.wind_frame(frame, Some(kw), r#not, true, node),
                Keyword::OneOf { one_of } => {
                    for one_of in &**one_of {
                        self.wind_frame(frame, Some(kw), one_of, true, node);
                    }
                }
                Keyword::Ref { r#ref } => {
                    if let Some((referent, _dynamic)) = self.index.fetch(r#ref) {
                        self.wind_frame(frame, Some(kw), referent, true, node);
                    } else {
                        invalidate(
                            &self.filter,
                            &mut self.stack[frame],
                            Outcome::ReferenceNotFound(r#ref),
                            self.next_tape_index,
                        );
                    }
                }
                Keyword::Then { then } => self.wind_frame(frame, Some(kw), then, true, node),

                _ => (), // Not an in-place application.
            }
        }
    }

    #[inline]
    fn visit_array<'n, N: AsNode>(&mut self, items: &[N], my_tape_index: i32) {
        let active = *self.active.last().unwrap() as usize..self.stack.len();

        #[inline(never)]
        fn all_unique<N: AsNode>(items: &[N]) -> bool {
            use itertools::Itertools;

            let mut sorted = items.iter().collect::<Vec<_>>();
            sorted.sort_by(|a, b| crate::node::compare(*a, *b));

            sorted
                .iter()
                .tuple_windows()
                .all(|(a, b)| crate::node::compare(*a, *b).is_ne())
        }

        for frame in &mut self.stack[active] {
            if frame.kinds & KIND_CONTAINER == 0 {
                continue;
            }
            for kw in frame.keywords {
                let invalid: Outcome<'s, A> = match kw {
                    Keyword::MaxItems { max_items } => {
                        if items.len() <= *max_items {
                            continue;
                        }
                        Outcome::MaxItemsExceeded(*max_items as u32, items.len() as u32)
                    }
                    Keyword::MinItems { min_items } => {
                        if items.len() >= *min_items {
                            continue;
                        }
                        Outcome::MinItemsNotMet(*min_items as u32, items.len() as u32)
                    }
                    Keyword::UniqueItems {} => {
                        if all_unique(items) {
                            continue;
                        }
                        Outcome::ItemsNotUnique
                    }
                    Keyword::MinContains { min_contains } => {
                        if frame.counter >= *min_contains as u32 {
                            continue;
                        }
                        Outcome::MinContainsNotMet(*min_contains as u32, items.len() as u32)
                    }
                    Keyword::MaxContains { max_contains } => {
                        if frame.counter <= *max_contains as u32 {
                            continue;
                        }
                        Outcome::MaxContainsExceeded(*max_contains as u32, items.len() as u32)
                    }
                    _ => continue,
                };
                invalidate(&self.filter, frame, invalid, my_tape_index);
            }
        }
    }

    #[inline]
    fn visit_object<'n, N: AsNode>(&mut self, fields: &N::Fields, my_tape_index: i32) {
        let active = *self.active.last().unwrap() as usize..self.stack.len();

        for frame in &mut self.stack[active] {
            if frame.kinds & KIND_CONTAINER == 0 {
                continue;
            }
            for kw in frame.keywords {
                let invalid: Outcome<'s, A> = match kw {
                    Keyword::MaxProperties { max_properties } => {
                        if fields.len() <= *max_properties {
                            continue;
                        }
                        Outcome::MaxPropertiesExceeded(*max_properties as u32, fields.len() as u32)
                    }
                    Keyword::MinProperties { min_properties } => {
                        if fields.len() >= *min_properties {
                            continue;
                        }
                        Outcome::MinPropertiesNotMet(*min_properties as u32, fields.len() as u32)
                    }
                    Keyword::Properties { properties } => {
                        // Fail if any remaining, un-walked properties were required.
                        let Some((property, _schema)) = (*properties)[frame.counter as usize..]
                            .iter()
                            .filter(|(property, _)| property.as_bytes()[0] != b'?')
                            .next()
                        else {
                            continue;
                        };
                        Outcome::MissingRequiredProperty(property)
                    }
                    _ => continue,
                };
                invalidate(&self.filter, frame, invalid, my_tape_index);
            }
        }
    }

    #[inline]
    fn visit_string(&mut self, val: &str, my_tape_index: i32) {
        let active = *self.active.last().unwrap() as usize..self.stack.len();

        // Parse `val` as a number at most once per visit, shared by numeric
        // `format` validation and the x-str bound checks below.
        // Outer `None` = "not yet parsed"
        // inner `None` = "not a finite number" which isn't orderable
        let mut as_number: Option<Option<bigdecimal::BigDecimal>> = None;

        for frame in &mut self.stack[active] {
            if frame.kinds & KIND_STRING == 0 {
                continue;
            }
            for kw in frame.keywords {
                let invalid: Outcome<'s, A> = match kw {
                    Keyword::Format { format } => {
                        // Numeric formats validate via the shared parse so a
                        // co-located x-str bound doesn't re-parse the value.
                        let ok = match format {
                            schema::formats::Format::Integer | schema::formats::Format::Number => {
                                format.validate_number(
                                    val,
                                    as_number
                                        .get_or_insert_with(|| {
                                            schema::formats::Format::parse_numeric(val)
                                        })
                                        .as_ref(),
                                )
                            }
                            _ => format.validate(val),
                        };
                        if ok {
                            continue;
                        }
                        Outcome::FormatNotMatched(format)
                    }
                    Keyword::MaxLength { max_length } => {
                        if val.len() <= *max_length {
                            continue; // If UTF-8 bytes fit, then chars fit.
                        }
                        let chars = val.chars().count();
                        if chars <= *max_length {
                            continue;
                        }
                        Outcome::MaxLengthExceeded(*max_length as u32, chars as u32)
                    }
                    Keyword::MinLength { min_length } => {
                        if val.len() / 4 >= *min_length {
                            continue; // If 1/4 UTF-8 bytes fit, then chars fit.
                        }
                        let chars = val.chars().count();
                        if chars >= *min_length {
                            continue;
                        }
                        Outcome::MinLengthNotMet(*min_length as u32, chars as u32)
                    }
                    Keyword::Pattern { pattern } => {
                        if pattern.is_match(val) {
                            continue;
                        }
                        Outcome::PatternNotMatched
                    }
                    Keyword::XStrMinimum { x_str_minimum } => {
                        match as_number
                            .get_or_insert_with(|| schema::formats::Format::parse_numeric(val))
                        {
                            Some(num) if *num >= (**x_str_minimum) => continue,
                            // Number doesn't fit OR is non-finite.
                            _ => Outcome::XStrMinimumNotMet,
                        }
                    }
                    Keyword::XStrMaximum { x_str_maximum } => {
                        match as_number
                            .get_or_insert_with(|| schema::formats::Format::parse_numeric(val))
                        {
                            Some(num) if *num <= (**x_str_maximum) => continue,
                            // Number doesn't fit OR is non-finite.
                            _ => Outcome::XStrMaximumExceeded,
                        }
                    }
                    _ => continue,
                };
                invalidate(&self.filter, frame, invalid, my_tape_index);
            }
        }
    }

    #[inline]
    fn visit_number<T>(&mut self, val: T, my_tape_index: i32)
    where
        T: number::Ops<u64> + number::Ops<i64> + number::Ops<f64> + Copy,
    {
        let active = *self.active.last().unwrap() as usize..self.stack.len();

        for frame in &mut self.stack[active] {
            if frame.kinds & KIND_NUMBER == 0 {
                continue;
            }
            for kw in frame.keywords {
                let invalid: Outcome<'s, A> = match kw {
                    Keyword::MinimumPosInt { minimum } => {
                        if val.json_cmp(*minimum).is_ge() {
                            continue;
                        }
                        Outcome::MinimumNotMet
                    }
                    Keyword::MinimumNegInt { minimum } => {
                        if val.json_cmp(*minimum).is_ge() {
                            continue;
                        }
                        Outcome::MinimumNotMet
                    }
                    Keyword::MinimumFloat { minimum } => {
                        if val.json_cmp(*minimum).is_ge() {
                            continue;
                        }
                        Outcome::MinimumNotMet
                    }

                    Keyword::MaximumPosInt { maximum } => {
                        if val.json_cmp(*maximum).is_le() {
                            continue;
                        }
                        Outcome::MaximumExceeded
                    }
                    Keyword::MaximumNegInt { maximum } => {
                        if val.json_cmp(*maximum).is_le() {
                            continue;
                        }
                        Outcome::MaximumExceeded
                    }
                    Keyword::MaximumFloat { maximum } => {
                        if val.json_cmp(*maximum).is_le() {
                            continue;
                        }
                        Outcome::MaximumExceeded
                    }

                    Keyword::ExclusiveMinimumPosInt { exclusive_minimum } => {
                        if val.json_cmp(*exclusive_minimum).is_gt() {
                            continue;
                        }
                        Outcome::ExclusiveMinimumNotMet
                    }
                    Keyword::ExclusiveMinimumNegInt { exclusive_minimum } => {
                        if val.json_cmp(*exclusive_minimum).is_gt() {
                            continue;
                        }
                        Outcome::ExclusiveMinimumNotMet
                    }
                    Keyword::ExclusiveMinimumFloat { exclusive_minimum } => {
                        if val.json_cmp(*exclusive_minimum).is_gt() {
                            continue;
                        }
                        Outcome::ExclusiveMinimumNotMet
                    }

                    Keyword::ExclusiveMaximumPosInt { exclusive_maximum } => {
                        if val.json_cmp(*exclusive_maximum).is_lt() {
                            continue;
                        }
                        Outcome::ExclusiveMaximumExceeded
                    }
                    Keyword::ExclusiveMaximumNegInt { exclusive_maximum } => {
                        if val.json_cmp(*exclusive_maximum).is_lt() {
                            continue;
                        }
                        Outcome::ExclusiveMaximumExceeded
                    }
                    Keyword::ExclusiveMaximumFloat { exclusive_maximum } => {
                        if val.json_cmp(*exclusive_maximum).is_lt() {
                            continue;
                        }
                        Outcome::ExclusiveMaximumExceeded
                    }

                    Keyword::MultipleOfPosInt { multiple_of } => {
                        if val.is_multiple_of(*multiple_of) {
                            continue;
                        }
                        Outcome::MultipleOfNotMet
                    }
                    Keyword::MultipleOfNegInt { multiple_of } => {
                        if val.is_multiple_of(*multiple_of) {
                            continue;
                        }
                        Outcome::MultipleOfNotMet
                    }
                    Keyword::MultipleOfFloat { multiple_of } => {
                        if val.is_multiple_of(*multiple_of) {
                            continue;
                        }
                        Outcome::MultipleOfNotMet
                    }

                    _ => continue,
                };
                invalidate(&self.filter, frame, invalid, my_tape_index);
            }
        }
    }

    #[inline]
    fn visit_node<'n, N: AsNode>(
        &mut self,
        node: Node<'n, N>,
        node_type: types::Set,
        tape_index: i32,
    ) {
        let active = *self.active.last().unwrap() as usize..self.stack.len();

        for frame in &mut self.stack[active] {
            if frame.kinds & KIND_NODE == 0 {
                continue;
            }
            for kw in frame.keywords {
                let invalid: Outcome<'s, A> = match kw {
                    Keyword::False => Outcome::False,
                    Keyword::Type { r#type } => {
                        if *r#type & node_type != types::INVALID {
                            continue;
                        }
                        Outcome::TypeNotMet(*r#type)
                    }
                    Keyword::Const { r#const } => {
                        if crate::node::compare_node(&node, &r#const.as_node()).is_eq() {
                            continue;
                        }
                        Outcome::ConstNotMatched
                    }
                    Keyword::Enum { r#enum } => {
                        if r#enum.iter().any(|r#enum| {
                            crate::node::compare_node(&node, &r#enum.as_node()).is_eq()
                        }) {
                            continue;
                        }
                        Outcome::EnumNotMatched
                    }
                    Keyword::Annotation { annotation } => {
                        if let Some(outcome) = (self.filter)(Outcome::Annotation(annotation)) {
                            frame.outcomes.push(ScopedOutcome {
                                outcome,
                                schema_curi: schema::get_curi(frame.keywords),
                                tape_index,
                            });
                        }
                        continue;
                    }

                    _ => continue,
                };
                invalidate(&self.filter, frame, invalid, tape_index);
            }
        }
    }

    // Only in-place applications remain at the root. Keep their frames until
    // we know which parents contributed annotations to the final result.
    #[inline]
    pub fn unwind_root<const TRACK_ROOT: bool>(&mut self, mut visit: impl FnMut(&'s A)) {
        const APPLIED_ANNOTATION: u8 = FLAG_APPLIED | FLAG_ANNOTATED;
        let mut annotated = self.stack[0].flags & FLAG_ANNOTATED != 0;
        for i in (1..self.stack.len()).rev() {
            let (parents, frames) = self.stack.split_at_mut(i);
            let frame = &mut frames[0];
            let parent = &mut parents[frame.parent_frame as usize];
            Self::unwind_into::<TRACK_ROOT>(&self.filter, frame, parent, 0, 0);
            if !TRACK_ROOT {
                self.stack.truncate(i);
                continue;
            }
            annotated |= frame.flags & APPLIED_ANNOTATION == APPLIED_ANNOTATION;

            // We only need the branch decision and schema. In particular, append
            // leaves the child's buffer allocated even after moving every outcome.
            if frame.outcomes.capacity() != 0 {
                frame.outcomes = Vec::new();
            }
            frame.speculative = None;
        }
        Self::finish_frame(&self.filter, &mut self.stack[0], 0);

        if TRACK_ROOT && annotated && is_valid(self.stack[0].flags) {
            // Parents precede their children. Discarding a branch discards its subtree.
            self.stack[0].flags |= FLAG_APPLIED;
            for i in 0..self.stack.len() {
                let parent = self.stack[i].parent_frame as usize;
                if self.stack[parent].flags & FLAG_APPLIED == 0 {
                    self.stack[i].flags &= !FLAG_APPLIED;
                    continue;
                }
                if self.stack[i].flags & APPLIED_ANNOTATION != APPLIED_ANNOTATION {
                    continue;
                }
                for kw in self.stack[i].keywords {
                    if let Keyword::Annotation { annotation } = kw {
                        visit(annotation);
                    }
                }
            }
        }
        self.stack.truncate(1);
    }

    #[inline]
    fn unwind_frame(&mut self, child_index: usize, tape_index: i32) {
        // Unwind the top Frame in place, and only then drop it. Popping it by
        // value was an observed hot-spot: the Frame was typically just written
        // by wind_frame, and moving it whole stalls on those pending stores.
        let top = self.stack.len() - 1;
        let (parents, frame) = self.stack.split_at_mut(top);
        let frame = &mut frame[0];
        let parent = &mut parents[frame.parent_frame as usize];

        Self::unwind_into::<false>(&self.filter, frame, parent, child_index, tape_index);
        self.stack.truncate(top);
    }

    #[inline]
    fn finish_frame(filter: &F, frame: &mut Frame<'s, A>, tape_index: i32) {
        if frame.kinds & KIND_ANY_OR_ONE_OF != 0 {
            for kw in frame.keywords {
                let invalid = match kw {
                    Keyword::AnyOf { .. } => {
                        if frame.flags & FLAG_VALID_ANY_OF != 0 {
                            continue;
                        }
                        Outcome::AnyOfNotMatched
                    }
                    Keyword::OneOf { .. } => {
                        if frame.flags & FLAG_VALID_ONE_OF != 0 {
                            continue;
                        }
                        Outcome::OneOfNotMatched
                    }
                    _ => continue,
                };
                invalidate(filter, frame, invalid, tape_index);
            }
        }
        if frame.speculative.is_some() {
            unwind_speculative(frame);
        }
    }

    #[inline]
    fn unwind_into<const TRACK_ROOT: bool>(
        filter: &F,
        frame: &mut Frame<'s, A>,
        parent: &mut Frame<'s, A>,
        child_index: usize,
        tape_index: i32,
    ) {
        Self::finish_frame(filter, frame, tape_index);
        let parent_keyword = frame.parent_keyword.unwrap();

        enum Handling {
            InPlace,
            Child,
            Neither,
        }

        let handling = match parent_keyword {
            // Property name applications:
            Keyword::PropertyNames { .. } => Handling::Neither,

            // In-place applications:
            Keyword::AllOf { .. }
            | Keyword::Ref { .. }
            | Keyword::DynamicRef { .. }
            | Keyword::DependentSchemas { .. } => Handling::InPlace,
            Keyword::AnyOf { .. } => {
                if is_invalid(frame.flags) {
                    return;
                }
                parent.flags |= FLAG_VALID_ANY_OF;
                Handling::InPlace
            }
            Keyword::OneOf { .. } => {
                if is_invalid(frame.flags) {
                    return;
                } else if parent.flags & FLAG_VALID_ONE_OF != 0 {
                    invalidate(filter, parent, Outcome::OneOfMultipleMatched, tape_index);
                } else {
                    parent.flags |= FLAG_VALID_ONE_OF;
                }
                Handling::InPlace
            }
            Keyword::If { .. } => {
                if is_invalid(frame.flags) {
                    parent.flags |= FLAG_VALID_IF_ELSE;
                    return;
                }
                parent.flags |= FLAG_VALID_IF_THEN;
                Handling::InPlace
            }
            Keyword::Then { .. } => {
                if parent.flags & FLAG_VALID_IF_THEN == 0 {
                    return;
                }
                Handling::InPlace
            }
            Keyword::Else { .. } => {
                if parent.flags & FLAG_VALID_IF_ELSE == 0 {
                    return;
                }
                Handling::InPlace
            }
            Keyword::Not { .. } => {
                frame.outcomes.clear();

                if is_valid(frame.flags) {
                    if let Some(outcome) = filter(Outcome::NotIsValid) {
                        frame.outcomes.push(ScopedOutcome {
                            outcome,
                            schema_curi: schema::get_curi(&frame.keywords),
                            tape_index,
                        });
                    }
                }
                frame.flags ^= FLAG_INVALID;
                Handling::InPlace
            }

            // Child applications:
            Keyword::Contains { .. } => {
                if is_invalid(frame.flags) {
                    return;
                }
                parent.counter += 1;
                Handling::Child
            }
            Keyword::PatternProperties { .. }
            | Keyword::PrefixItems { .. }
            | Keyword::Items { .. }
            | Keyword::Properties { .. }
            | Keyword::AdditionalProperties { .. } => Handling::Child,

            // Unevaluated applications have bespoke handling.
            Keyword::UnevaluatedItems { .. } | Keyword::UnevaluatedProperties { .. } => {
                unwind_unevaluated(
                    child_index as u32,
                    frame.flags,
                    std::mem::take(&mut frame.outcomes),
                    parent,
                );
                return;
            }

            _ => unreachable!("{parent_keyword:?}"),
        };

        // A successful `not` discards the annotations of its failing subschema.
        if TRACK_ROOT && !matches!(parent_keyword, Keyword::Not { .. }) {
            frame.flags |= FLAG_APPLIED;
        }
        if parent.outcomes.is_empty() {
            std::mem::swap(&mut parent.outcomes, &mut frame.outcomes);
        } else {
            parent.outcomes.append(&mut frame.outcomes);
        }

        if is_invalid(frame.flags) {
            parent.flags |= FLAG_INVALID;
            return;
        }

        let Some(parent_speculative) = parent.speculative.as_mut() else {
            return;
        };

        match handling {
            Handling::InPlace => {
                let frame_speculative = frame.speculative.as_ref().unwrap();

                *parent_speculative.evaluated.view_bits_mut::<Lsb0>() |=
                    frame_speculative.evaluated.view_bits::<Lsb0>();
            }
            Handling::Child => {
                parent_speculative
                    .evaluated
                    .view_bits_mut::<Lsb0>()
                    .set(child_index, true);
            }
            Handling::Neither => {}
        }
    }
}

/// The KIND_* classes of a Keyword, by the validation passes which examine it.
/// Only the low eight bits are stored in Frame::kinds.
#[inline(always)]
fn keyword_kinds<A: Annotation>(kw: &Keyword<A>) -> u16 {
    match kw {
        Keyword::Annotation { .. } => KIND_NODE as u16 | KIND_ANNOTATION,
        Keyword::Const { .. } | Keyword::Enum { .. } | Keyword::False | Keyword::Type { .. } => {
            KIND_NODE as u16
        }

        Keyword::Properties { .. } => (KIND_PROPERTIES | KIND_CONTAINER) as u16,
        Keyword::AdditionalProperties { .. } | Keyword::PatternProperties { .. } => {
            KIND_PROPERTIES as u16
        }
        Keyword::UnevaluatedProperties { .. } => KIND_PROPERTIES as u16 | KIND_UNEVALUATED,
        Keyword::PropertyNames { .. } => KIND_PROPERTY_NAMES as u16,

        Keyword::Items { .. } | Keyword::PrefixItems { .. } => KIND_ITEMS as u16,
        Keyword::Contains { .. } => KIND_ITEMS as u16,
        Keyword::UnevaluatedItems { .. } => KIND_ITEMS as u16 | KIND_UNEVALUATED,

        Keyword::MaxContains { .. }
        | Keyword::MaxItems { .. }
        | Keyword::MaxProperties { .. }
        | Keyword::MinContains { .. }
        | Keyword::MinItems { .. }
        | Keyword::MinProperties { .. }
        | Keyword::UniqueItems {} => KIND_CONTAINER as u16,

        Keyword::Format { .. }
        | Keyword::MaxLength { .. }
        | Keyword::MinLength { .. }
        | Keyword::Pattern { .. }
        | Keyword::XStrMaximum { .. }
        | Keyword::XStrMinimum { .. } => KIND_STRING as u16,

        Keyword::ExclusiveMaximumFloat { .. }
        | Keyword::ExclusiveMaximumNegInt { .. }
        | Keyword::ExclusiveMaximumPosInt { .. }
        | Keyword::ExclusiveMinimumFloat { .. }
        | Keyword::ExclusiveMinimumNegInt { .. }
        | Keyword::ExclusiveMinimumPosInt { .. }
        | Keyword::MaximumFloat { .. }
        | Keyword::MaximumNegInt { .. }
        | Keyword::MaximumPosInt { .. }
        | Keyword::MinimumFloat { .. }
        | Keyword::MinimumNegInt { .. }
        | Keyword::MinimumPosInt { .. }
        | Keyword::MultipleOfFloat { .. }
        | Keyword::MultipleOfNegInt { .. }
        | Keyword::MultipleOfPosInt { .. } => KIND_NUMBER as u16,

        Keyword::AnyOf { .. } | Keyword::OneOf { .. } => KIND_IN_PLACE | KIND_ANY_OR_ONE_OF as u16,
        Keyword::AllOf { .. }
        | Keyword::DependentSchemas { .. }
        | Keyword::DynamicRef { .. }
        | Keyword::Else { .. }
        | Keyword::If { .. }
        | Keyword::Not { .. }
        | Keyword::Ref { .. }
        | Keyword::Then { .. } => KIND_IN_PLACE,

        Keyword::Anchor { .. }
        | Keyword::Definitions { .. }
        | Keyword::Defs { .. }
        | Keyword::DynamicAnchor { .. }
        | Keyword::Id { .. } => 0,
    }
}

#[inline(never)]
fn unwind_unevaluated<'s, A: Annotation>(
    child_index: u32,
    frame_flags: u8,
    mut frame_outcomes: Vec<ScopedOutcome<'s, A>>,
    parent: &mut Frame<'s, A>,
) {
    let parent_speculative = parent.speculative.as_mut().unwrap();

    if is_invalid(frame_flags) {
        parent_speculative
            .invalid_unevaluated
            .as_mut()
            .unwrap()
            .view_bits_mut::<Lsb0>()
            .set(child_index as usize, true);
    }
    parent_speculative
        .outcomes_unevaluated
        .extend(frame_outcomes.drain(..).map(
            |ScopedOutcome {
                 outcome,
                 schema_curi,
                 tape_index,
             }| (child_index, tape_index, schema_curi, outcome),
        ));
}

#[inline(never)]
fn unwind_speculative<'s, A: Annotation>(frame: &mut Frame<'s, A>) {
    let speculative = frame.speculative.as_mut().unwrap();

    let Some(invalid_unevaluated) = speculative.invalid_unevaluated.as_mut() else {
        // This in-place child tracks evaluations but doesn't
        // have an unevaluated* keyword itself. Nothing to do.
        return;
    };

    let evaluated = speculative.evaluated.view_bits_mut::<Lsb0>();
    let invalid_unevaluated = invalid_unevaluated.view_bits_mut::<Lsb0>();

    // Remove outcomes from speculative unevaluatedProperties/Items applications
    // where the child was in fact evaluated elsewhere. Then apply the remainder
    // (from actually-unevaluated children) to outcomes.
    frame
        .outcomes
        .extend(speculative.outcomes_unevaluated.drain(..).filter_map(
            |(child_index, tape_index, schema_curi, outcome)| {
                if evaluated[child_index as usize] {
                    None
                } else {
                    Some(ScopedOutcome {
                        outcome,
                        schema_curi,
                        tape_index,
                    })
                }
            },
        ));

    // For each child, if our speculative validation succeeded then the
    // child is no longer unevaluated.
    //
    // Note our parent could *also* have a unevaluatedItems/Properties keyword,
    // so a post-condition is that this frame's `evaluated` must reflect the
    // correct application of successful speculative validations.
    //
    // Also note that these bit fields may have extra untouched bits at the end,
    // because we allocate a whole number of u32's. This is the reason we track
    // invalid_unevaluated instead of valid_unevaluated: it means the untouched
    // bits are implicitly valid when inverted and or'd into `evaluated`.
    let valid_unevaluated = !invalid_unevaluated;
    *evaluated |= &*valid_unevaluated;

    // If any child remains un-evaluated, then we now
    // know it also failed speculative validation.
    if !evaluated.all() {
        frame.flags |= FLAG_INVALID;
    }
}

#[inline(never)]
fn invalidate<'s, A, F>(
    filter: &F,
    frame: &mut Frame<'s, A>,
    invalid: Outcome<'s, A>,
    tape_index: i32,
) where
    A: Annotation,
    F: Fn(Outcome<'s, A>) -> Option<Outcome<'s, A>>,
{
    frame.flags |= FLAG_INVALID;

    if let Some(outcome) = filter(invalid) {
        frame.outcomes.push(ScopedOutcome {
            outcome,
            schema_curi: schema::get_curi(frame.keywords),
            tape_index,
        });
    }
}

#[inline(never)]
fn resolve_dynamic_ref<'s, A: Annotation>(
    dynamic_ref: &'s str,
    mut frame: usize,
    index: &schema::Index<'s, A>,
    stack: &[Frame<'s, A>],
) -> Option<&'s Schema<A>> {
    let mut scope = Vec::new();
    let mut scratch = String::new();
    scratch.push_str(dynamic_ref);

    let Some((referent, dynamic)) = index.fetch(&scratch) else {
        return None;
    };
    if !dynamic {
        // "Bookending requirement": if the resource of a $dynamicRef does not itself
        // declare a matched $dynamicAnchor, then it behaves as a regular $ref.
        return Some(referent);
    }
    scope.push(referent);

    // Map http://some/path#anchor to #anchor.
    let anchor = dynamic_ref.rfind('#').map(|i| &dynamic_ref[i..]).unwrap();

    // Walk the stack, searching for an alternative $dynamicAnchor match.
    while let Some(kw) = stack[frame].parent_keyword {
        frame = stack[frame].parent_frame as usize;

        if !matches!(kw, Keyword::Ref { .. } | Keyword::DynamicRef { .. }) {
            continue; // Only $ref and $dynamicRef can change the base URL.
        }
        // Lookup and remove the fragment (if present) of `frame` URI to obtain its base URI.
        let curi = &**schema::get_curi(&stack[frame].keywords);
        let base_uri = curi.rfind("#").map_or(curi, |i| &curi[..i]);

        scratch.clear();
        scratch.push_str(base_uri);
        scratch.push_str(anchor);

        if let Some((referent, dynamic)) = index.fetch(&scratch) {
            if dynamic {
                scope.push(referent);
            }
        };
    }

    // The last (root-most) dynamic-scope schema is the one we want.
    scope.pop()
}

#[inline(always)]
fn is_valid(frame_flags: u8) -> bool {
    frame_flags & FLAG_INVALID == 0
}
#[inline(always)]
fn is_invalid(frame_flags: u8) -> bool {
    frame_flags & FLAG_INVALID != 0
}

#[cfg(test)]
mod tests {
    use crate::schema;

    // Builds `schema`, then reports whether `doc` validates against it.
    fn validates(schema: serde_json::Value, doc: serde_json::Value) -> bool {
        let schema = schema::build::build_schema::<schema::CoreAnnotation>(
            &url::Url::parse("https://example.com/schema.json").unwrap(),
            &schema,
        )
        .unwrap();

        let mut builder = schema::index::Builder::new();
        builder.add(&schema).unwrap();
        builder.verify_references().unwrap();
        let index = builder.into_index();

        let mut validator = crate::Validator::new(&index);
        validator.validate(&schema, &doc, |o| Some(o)).0
    }

    // Use this test to debug a failing test case, by updating `schema` and `doc`.
    #[test]
    fn test_case_debug() {
        let schema: serde_json::Value = serde_json::json!(
            {
                "items": [{"const": "hi"}],
                "additionalItems": {"const": "a"}
            }
        );
        let doc: serde_json::Value = serde_json::json!(["hi", "a", "B"]);

        let schema = schema::build::build_schema::<schema::CoreAnnotation>(
            &url::Url::parse("https://example.com/schema.json").unwrap(),
            &schema,
        )
        .unwrap();

        insta::assert_debug_snapshot!(&schema, @r###"
        Schema {
            keywords: [
                Id {
                    curi: "https://example.com/schema.json",
                    explicit: false,
                },
                PrefixItems {
                    prefix_items: [
                        Schema {
                            keywords: [
                                Id {
                                    curi: "https://example.com/schema.json#/items/0",
                                    explicit: false,
                                },
                                Const {
                                    const: String("hi"),
                                },
                            ],
                        },
                    ],
                },
                Items {
                    items: Schema {
                        keywords: [
                            Id {
                                curi: "https://example.com/schema.json#/additionalItems",
                                explicit: false,
                            },
                            Const {
                                const: String("a"),
                            },
                        ],
                    },
                },
            ],
        }
        "###);

        let mut builder = schema::index::Builder::new();
        builder.add(&schema).unwrap();
        builder.verify_references().unwrap();
        let index = builder.into_index();

        let mut validator = crate::Validator::new(&index);
        let (valid, outcomes) = validator.validate(
            &schema,
            &doc,
            |outcome| Some(outcome), // No filtering.
        );

        insta::assert_debug_snapshot!((valid, outcomes), @r###"
        (
            false,
            [
                ScopedOutcome {
                    outcome: ConstNotMatched,
                    schema_curi: "https://example.com/schema.json#/additionalItems",
                    tape_index: 3,
                },
            ],
        )
        "###);
    }

    #[test]
    fn test_x_str_bounds() {
        // Inclusive landmark bounds, including a negative power-of-ten minimum.
        let schema = serde_json::json!({
            "type": "string",
            "format": "integer",
            "x-str-minimum": "-10",
            "x-str-maximum": "100",
        });
        assert!(validates(schema.clone(), serde_json::json!("0")));
        assert!(validates(schema.clone(), serde_json::json!("-10"))); // inclusive min
        assert!(validates(schema.clone(), serde_json::json!("100"))); // inclusive max
        assert!(!validates(schema.clone(), serde_json::json!("-11")));
        assert!(!validates(schema.clone(), serde_json::json!("101")));

        // With `format` present, a non-numeric string is rejected by `format`.
        assert!(!validates(schema, serde_json::json!("not a number")));

        // The bound alone also rejects it: a declared range admits only finite
        // numbers, so even without `format` a non-numeric string fails.
        assert!(!validates(
            serde_json::json!({"type": "string", "x-str-maximum": "100"}),
            serde_json::json!("not a number"),
        ));
    }

    #[test]
    fn test_x_str_bounds_compare_numeric_value() {
        // The instance is compared to the bound by numeric value, not string
        // bytes. With min == max == "100", only values equal to 100 pass.
        let schema = serde_json::json!({
            "type": "string",
            "x-str-minimum": "100",
            "x-str-maximum": "100",
        });

        // Different text, same numeric value.
        assert!(validates(schema.clone(), serde_json::json!("100")));
        assert!(validates(schema.clone(), serde_json::json!("100.0")));
        assert!(validates(schema.clone(), serde_json::json!("100.00")));
        // A leading zero doesn't change the value.
        assert!(validates(schema.clone(), serde_json::json!("0100")));

        // Numerically outside the bound.
        assert!(!validates(schema.clone(), serde_json::json!("101")));
        assert!(!validates(schema, serde_json::json!("99")));

        // Fractional bounds compare with full decimal precision — e.g. limits
        // derived from a NUMERIC(4,2) column.
        let schema = serde_json::json!({
            "type": "string",
            "format": "number",
            "x-str-minimum": "-99.99",
            "x-str-maximum": "99.99",
        });
        assert!(validates(schema.clone(), serde_json::json!("10.5")));
        assert!(validates(schema.clone(), serde_json::json!("99.99")));
        assert!(validates(schema.clone(), serde_json::json!("-99.99")));
        assert!(!validates(schema.clone(), serde_json::json!("99.991")));
        assert!(!validates(schema.clone(), serde_json::json!("-100")));
        // Non-numeric historical data (e.g. "n/a") violates the bound — which
        // is exactly why relaxed write schemas must strip x-str bounds.
        assert!(!validates(schema, serde_json::json!("n/a")));
    }

    #[test]
    fn test_x_str_maximum_beyond_u64() {
        // A type-edge bound at u64::MAX (18446744073709551615) — which a native
        // `maximum` could not represent without loss — and beyond-64-bit instances.
        let schema = serde_json::json!({
            "type": "string",
            "format": "integer",
            "x-str-maximum": "18446744073709551615", // u64::MAX
        });

        assert!(validates(
            schema.clone(),
            serde_json::json!("18446744073709551615")
        )); // == maximum
        assert!(validates(
            schema.clone(),
            serde_json::json!("18446744073709551614")
        )); // below
        assert!(!validates(
            schema,
            serde_json::json!("18446744073709551616")
        )); // u64::MAX + 1, exceeds
    }

    #[test]
    fn test_x_str_bounds_reject_non_finite_instances() {
        // `format: number` permits the textual forms NaN/Infinity/-Infinity,
        // but a declared bound is a range of finite numbers which a non-finite
        // value does not fit: a connector sizing a column from these bounds
        // must never see a value outside them.
        let schema = serde_json::json!({
            "type": "string",
            "format": "number",
            "x-str-minimum": "0",
            "x-str-maximum": "100",
        });

        assert!(!validates(schema.clone(), serde_json::json!("NaN")));
        assert!(!validates(schema.clone(), serde_json::json!("Infinity")));
        assert!(!validates(schema.clone(), serde_json::json!("-Infinity")));

        // Finite numeric strings are bound-checked as usual.
        assert!(validates(schema.clone(), serde_json::json!("50")));
        assert!(!validates(schema, serde_json::json!("101")));

        // Absent any x-str bound, non-finite values remain valid `format: number`.
        let unbounded = serde_json::json!({"type": "string", "format": "number"});
        assert!(validates(unbounded, serde_json::json!("NaN")));
    }

    #[test]
    fn test_recursion_overflow() {
        let schema: serde_json::Value = serde_json::json!({
            "$id": "http://example.com/recursive-schema",
            "$defs": {
                "nodeA": {
                    "allOf": [
                        {"$ref": "#/$defs/nodeB"},
                        {"$ref": "#/$defs/nodeB"},
                        {"$ref": "#/$defs/nodeB"},
                    ]
                },
                "nodeB": {
                    "allOf": [
                        {"$ref": "#/$defs/nodeA"},
                        {"$ref": "#/$defs/nodeA"}
                    ]
                }
            },
            "$ref": "#/$defs/nodeA"
        });
        let doc = serde_json::json!("test");

        let schema = schema::build::build_schema::<schema::CoreAnnotation>(
            &url::Url::parse("http://example.com/recursive-schema").unwrap(),
            &schema,
        )
        .unwrap();

        let mut builder = schema::index::Builder::new();
        builder.add(&schema).unwrap();
        builder.verify_references().unwrap();
        let index = builder.into_index();

        let mut validator = crate::Validator::new(&index);
        let (valid, outcomes) = validator.validate(&schema, &doc, |outcome| {
            matches!(outcome, crate::validator::Outcome::RecursionDepthExceeded).then_some(outcome)
        });

        assert!(!valid);
        assert_eq!(outcomes.len(), 384);
    }
}
