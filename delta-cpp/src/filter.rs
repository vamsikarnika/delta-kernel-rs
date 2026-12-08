//! Turns the filter Gluten pushes with a split into a kernel [`Predicate`].
//!
//! Wire format: a serialized Substrait `ExtendedExpression` (the filter, the scan's base schema
//! and the plan's function table). The kernel uses the predicate only to skip row groups whose
//! footer statistics prove that no row can match. It never removes rows inside a group, and the
//! engine above re-applies the original filter to everything we return, so the contract is a
//! superset: every row the filter matches must still be returned. Anything uncertain is kept.
//!
//! Supported: comparisons, `is_null`, `is_not_null`, `and`, `or`, `not` and `IN` lists, over
//! top-level columns of boolean, integral, string or date type and literals of the same kind.
//! Everything else (functions, casts, nested fields, floating point, decimals, timestamps, nulls
//! as literals) is left out.
//!
//! What "left out" means depends on where it sits. A top-level `AND` is split into conjuncts and
//! each one is kept or dropped on its own, because dropping a conjunct only widens the result.
//! Under an `OR` or a `NOT` dropping would narrow the result, so there one unsupported part makes
//! the whole `OR` / `NOT` unsupported.
//!
//! Column names are matched against the physical schema of the split. Gluten rewrites a Delta
//! scan's filters to physical names when column mapping is on, so no translation is needed here.
//! A name that is not a top-level column of that schema (a partition column, say) is unsupported.
use std::collections::HashMap;
use std::sync::Arc;

use delta_kernel::expressions::{ColumnName, Expression, Predicate, Scalar};
use delta_kernel::schema::{DataType, PrimitiveType, SchemaRef};
use delta_kernel::PredicateRef;
use prost::Message;
use substrait::proto::expression::literal::LiteralType;
use substrait::proto::expression::{field_reference, reference_segment, RexType};
use substrait::proto::extensions::simple_extension_declaration::MappingType;
use substrait::proto::r#type::Kind;
use substrait::proto::{expression_reference, function_argument, Expression as SExpr};
use substrait::proto::{ExtendedExpression, Type as SType};

/// What was pushed: the predicate and how many conjuncts it holds.
pub struct Pushed {
    pub predicate: PredicateRef,
    pub conjuncts: u32,
}

/// Bytes that are not a valid Substrait `ExtendedExpression`: the filter cannot be read at all,
/// for instance because the caller speaks a newer Substrait than this build. It is the only way
/// [`lower`] fails, and a type of its own so that a caller which wants to treat exactly this as "no
/// pushdown" cannot also swallow an error of another kind added later.
#[derive(Debug)]
pub struct DecodeError(pub String);

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Decodes `bytes` and lowers what it can to a predicate over `schema`.
///
/// `Ok(None)` means nothing can be pushed (no filter, or nothing in it is supported); the read is
/// then unfiltered. `Err` is only for bytes that are not a valid `ExtendedExpression`.
pub fn lower(bytes: &[u8], schema: &SchemaRef) -> Result<Option<Pushed>, DecodeError> {
    if bytes.is_empty() {
        return Ok(None);
    }
    let ext = ExtendedExpression::decode(bytes)
        .map_err(|e| DecodeError(format!("cannot decode the pushed filter: {e}")))?;
    let Some(base) = ext.base_schema.as_ref() else {
        return Ok(None);
    };
    let Some(columns) = top_level_names(base) else {
        return Ok(None);
    };
    let functions: HashMap<u32, String> = ext
        .extensions
        .iter()
        .filter_map(|d| match &d.mapping_type {
            Some(MappingType::ExtensionFunction(f)) => Some((f.function_anchor, f.name.clone())),
            _ => None,
        })
        .collect();
    let Some(expr) = ext
        .referred_expr
        .into_iter()
        .next()
        .and_then(|r| match r.expr_type {
            Some(expression_reference::ExprType::Expression(e)) => Some(e),
            _ => None,
        })
    else {
        return Ok(None);
    };
    let cx = Cx {
        columns,
        functions,
        schema,
    };
    let mut conjuncts = vec![];
    cx.conjuncts(&expr, &mut conjuncts);
    Ok(match conjuncts.len() {
        0 => None,
        n => Some(Pushed {
            predicate: Arc::new(Predicate::and_from(conjuncts)),
            conjuncts: n as u32,
        }),
    })
}

/// A Substrait `NamedStruct` lists names depth-first, nested struct fields included, while a field
/// reference counts only top-level fields. Returns the names of the top-level fields, or `None` if
/// the list does not add up (then no field reference can be trusted).
fn top_level_names(base: &substrait::proto::NamedStruct) -> Option<Vec<String>> {
    let types: &[SType] = match base.r#struct.as_ref() {
        Some(s) => &s.types,
        // No types: take the names as a flat list.
        None => return Some(base.names.clone()),
    };
    fn nested(t: &SType) -> usize {
        match &t.kind {
            Some(Kind::Struct(s)) => s.types.iter().map(|c| 1 + nested(c)).sum(),
            Some(Kind::List(l)) => l.r#type.as_deref().map_or(0, nested),
            Some(Kind::Map(m)) => {
                m.key.as_deref().map_or(0, nested) + m.value.as_deref().map_or(0, nested)
            }
            _ => 0,
        }
    }
    let mut out = Vec::with_capacity(types.len());
    let mut at = 0;
    for t in types {
        out.push(base.names.get(at)?.clone());
        at += 1 + nested(t);
    }
    (at == base.names.len()).then_some(out)
}

struct Cx<'a> {
    columns: Vec<String>,
    functions: HashMap<u32, String>,
    schema: &'a SchemaRef,
}

#[derive(Clone, Copy, PartialEq)]
enum Op {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    IsNull,
    IsNotNull,
    And,
    Or,
    Not,
}

impl Op {
    fn from_name(name: &str) -> Option<Self> {
        Some(match name.split(':').next()? {
            "equal" | "eq" => Self::Eq,
            "not_equal" | "ne" | "neq" => Self::Ne,
            "lt" | "less_than" | "lessthan" => Self::Lt,
            "lte" | "less_than_or_equal" | "lessthanorequal" => Self::Le,
            "gt" | "greater_than" | "greaterthan" => Self::Gt,
            "gte" | "greater_than_or_equal" | "greaterthanorequal" => Self::Ge,
            "is_null" | "isnull" => Self::IsNull,
            "is_not_null" | "isnotnull" => Self::IsNotNull,
            "and" | "and_kleene" => Self::And,
            "or" | "or_kleene" => Self::Or,
            "not" => Self::Not,
            _ => return None,
        })
    }

    /// The operator with its operands swapped: `5 < x` is `x > 5`.
    fn mirrored(self) -> Self {
        match self {
            Self::Lt => Self::Gt,
            Self::Le => Self::Ge,
            Self::Gt => Self::Lt,
            Self::Ge => Self::Le,
            other => other,
        }
    }
}

enum Operand {
    Column(String),
    Literal(Lit),
}

enum Lit {
    Bool(bool),
    Int(i64),
    Str(String),
    Date(i32),
}

impl Cx<'_> {
    /// Collects the supported conjuncts of a top-level `AND`; anything else is one conjunct.
    fn conjuncts(&self, e: &SExpr, out: &mut Vec<Predicate>) {
        if let Some((Op::And, args)) = self.call(e) {
            for a in args {
                self.conjuncts(a, out);
            }
        } else if let Some(p) = self.exact(e) {
            out.push(p);
        }
    }

    /// Lowers `e` completely, or not at all.
    fn exact(&self, e: &SExpr) -> Option<Predicate> {
        match e.rex_type.as_ref()? {
            RexType::SingularOrList(list) => {
                let column = self.operand(list.value.as_deref()?)?;
                let Operand::Column(name) = column else {
                    return None;
                };
                if list.options.is_empty() {
                    return None;
                }
                let eqs = list
                    .options
                    .iter()
                    .map(|o| match self.operand(o)? {
                        Operand::Literal(l) => self.compare(Op::Eq, &name, l),
                        Operand::Column(_) => None,
                    })
                    .collect::<Option<Vec<_>>>()?;
                Some(Predicate::or_from(eqs))
            }
            RexType::ScalarFunction(_) => {
                let (op, args) = self.call(e)?;
                match op {
                    Op::And | Op::Or => {
                        if args.is_empty() {
                            return None;
                        }
                        let parts = args
                            .into_iter()
                            .map(|a| self.exact(a))
                            .collect::<Option<Vec<_>>>()?;
                        Some(if op == Op::And {
                            Predicate::and_from(parts)
                        } else {
                            Predicate::or_from(parts)
                        })
                    }
                    Op::Not => match args.as_slice() {
                        [a] => Some(Predicate::not(self.exact(a)?)),
                        _ => None,
                    },
                    Op::IsNull | Op::IsNotNull => match args.as_slice() {
                        [a] => {
                            let Operand::Column(name) = self.operand(a)? else {
                                return None;
                            };
                            self.column(&name)?;
                            let col = Expression::column(ColumnName::new([name]));
                            Some(if op == Op::IsNull {
                                Predicate::is_null(col)
                            } else {
                                Predicate::is_not_null(col)
                            })
                        }
                        _ => None,
                    },
                    cmp => match args.as_slice() {
                        [a, b] => match (self.operand(a)?, self.operand(b)?) {
                            (Operand::Column(c), Operand::Literal(l)) => self.compare(cmp, &c, l),
                            (Operand::Literal(l), Operand::Column(c)) => {
                                self.compare(cmp.mirrored(), &c, l)
                            }
                            _ => None,
                        },
                        _ => None,
                    },
                }
            }
            _ => None,
        }
    }

    /// The operator and arguments of a call to a function we know, or `None`.
    fn call<'e>(&self, e: &'e SExpr) -> Option<(Op, Vec<&'e SExpr>)> {
        let RexType::ScalarFunction(f) = e.rex_type.as_ref()? else {
            return None;
        };
        let op = Op::from_name(self.functions.get(&f.function_reference)?)?;
        let args = f
            .arguments
            .iter()
            .map(|a| match &a.arg_type {
                Some(function_argument::ArgType::Value(v)) => Some(v),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()?;
        Some((op, args))
    }

    fn operand(&self, e: &SExpr) -> Option<Operand> {
        match e.rex_type.as_ref()? {
            RexType::Selection(fr) => {
                // Only a reference into the base schema is a column of this file. Gluten leaves
                // the root type unset, which Substrait reads as the base schema; an outer
                // reference or the field of another expression is some other value, and lowering
                // it to the column with the same index would filter on the wrong stats.
                if !matches!(
                    fr.root_type,
                    None | Some(field_reference::RootType::RootReference(_))
                ) {
                    return None;
                }
                let field_reference::ReferenceType::DirectReference(seg) =
                    fr.reference_type.as_ref()?
                else {
                    return None;
                };
                let reference_segment::ReferenceType::StructField(sf) =
                    seg.reference_type.as_ref()?
                else {
                    return None;
                };
                // A child means a nested field, which is not supported.
                if sf.child.is_some() {
                    return None;
                }
                Some(Operand::Column(
                    self.columns.get(sf.field as usize)?.clone(),
                ))
            }
            RexType::Literal(l) => Some(Operand::Literal(match l.literal_type.as_ref()? {
                LiteralType::Boolean(b) => Lit::Bool(*b),
                LiteralType::I8(v) | LiteralType::I16(v) | LiteralType::I32(v) => {
                    Lit::Int(i64::from(*v))
                }
                LiteralType::I64(v) => Lit::Int(*v),
                LiteralType::String(s) => Lit::Str(s.clone()),
                LiteralType::VarChar(v) => Lit::Str(v.value.clone()),
                LiteralType::FixedChar(s) => Lit::Str(s.clone()),
                LiteralType::Date(d) => Lit::Date(*d),
                // Null, floating point, decimal, timestamps, binary: not supported.
                _ => return None,
            })),
            _ => None,
        }
    }

    /// The type of a top-level column of the split's schema.
    fn column(&self, name: &str) -> Option<&DataType> {
        self.schema.field(name).map(|f| f.data_type())
    }

    /// `column <op> literal`, with the literal converted to the column's own type.
    fn compare(&self, op: Op, name: &str, lit: Lit) -> Option<Predicate> {
        let DataType::Primitive(ty) = self.column(name)? else {
            return None;
        };
        // Row group stats order strings by their bytes. A column with a collation (Spark 4.x:
        // `UTF8_LCASE`, ...) compares by another order, so a row group the byte order rules out
        // can still hold a match, and Velox would never see it.
        if matches!(ty, PrimitiveType::String)
            && self
                .schema
                .field(name)
                .is_some_and(|f| f.metadata().contains_key("__COLLATIONS"))
        {
            return None;
        }
        let value: Scalar = match (ty, lit) {
            (PrimitiveType::Boolean, Lit::Bool(b)) => b.into(),
            (PrimitiveType::Byte, Lit::Int(v)) => i8::try_from(v).ok()?.into(),
            (PrimitiveType::Short, Lit::Int(v)) => i16::try_from(v).ok()?.into(),
            (PrimitiveType::Integer, Lit::Int(v)) => i32::try_from(v).ok()?.into(),
            (PrimitiveType::Long, Lit::Int(v)) => v.into(),
            (PrimitiveType::String, Lit::Str(s)) => s.into(),
            (PrimitiveType::Date, Lit::Date(d)) => Scalar::Date(d),
            _ => return None,
        };
        let col = Expression::column(ColumnName::new([name.to_string()]));
        let lit = Expression::literal(value);
        Some(match op {
            Op::Eq => Predicate::eq(col, lit),
            Op::Ne => Predicate::ne(col, lit),
            Op::Lt => Predicate::lt(col, lit),
            Op::Le => Predicate::le(col, lit),
            Op::Gt => Predicate::gt(col, lit),
            Op::Ge => Predicate::ge(col, lit),
            _ => return None,
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use arrow_array::{Array, Int32Array, RecordBatch, StringArray};
    use delta_kernel::schema::{StructField, StructType};
    use delta_kernel::FileMeta;
    use std::collections::BTreeMap;
    use substrait::proto::expression::field_reference::{ReferenceType, RootType};
    use substrait::proto::expression::{
        FieldReference, Literal, ReferenceSegment, ScalarFunction, SingularOrList,
    };
    use substrait::proto::extensions::{
        simple_extension_declaration::ExtensionFunction, SimpleExtensionDeclaration,
    };
    use substrait::proto::{
        expression::reference_segment::StructField as SField, FunctionArgument,
    };
    use substrait::proto::{ExpressionReference, NamedStruct};

    // ---- Substrait builders ------------------------------------------------------------------

    const FUNCTIONS: [&str; 12] = [
        "equal:any_any",
        "not_equal:any_any",
        "lt:any_any",
        "lte:any_any",
        "gt:any_any",
        "gte:any_any",
        "is_null:any",
        "is_not_null:any",
        "and:bool",
        "or:bool",
        "not:bool",
        "upper:str",
    ];

    fn anchor(name: &str) -> u32 {
        // The name up to the ':' of the signature, exactly: `not` is not `not_equal`.
        FUNCTIONS
            .iter()
            .position(|f| f.split(':').next() == Some(name))
            .unwrap() as u32
    }

    fn e(rex: RexType) -> SExpr {
        SExpr {
            rex_type: Some(rex),
        }
    }

    pub(crate) fn col(i: u32) -> SExpr {
        e(RexType::Selection(Box::new(FieldReference {
            reference_type: Some(ReferenceType::DirectReference(ReferenceSegment {
                reference_type: Some(reference_segment::ReferenceType::StructField(Box::new(
                    SField {
                        field: i as i32,
                        child: None,
                    },
                ))),
            })),
            root_type: Some(RootType::RootReference(Default::default())),
        })))
    }

    fn nested_col(i: u32) -> SExpr {
        let inner = ReferenceSegment {
            reference_type: Some(reference_segment::ReferenceType::StructField(Box::new(
                SField {
                    field: 0,
                    child: None,
                },
            ))),
        };
        e(RexType::Selection(Box::new(FieldReference {
            reference_type: Some(ReferenceType::DirectReference(ReferenceSegment {
                reference_type: Some(reference_segment::ReferenceType::StructField(Box::new(
                    SField {
                        field: i as i32,
                        child: Some(Box::new(inner)),
                    },
                ))),
            })),
            root_type: Some(RootType::RootReference(Default::default())),
        })))
    }

    fn lit(l: LiteralType) -> SExpr {
        e(RexType::Literal(Literal {
            literal_type: Some(l),
            ..Default::default()
        }))
    }
    pub(crate) fn i32_(v: i32) -> SExpr {
        lit(LiteralType::I32(v))
    }
    fn s_(v: &str) -> SExpr {
        lit(LiteralType::String(v.into()))
    }

    pub(crate) fn call(name: &str, args: Vec<SExpr>) -> SExpr {
        e(RexType::ScalarFunction(ScalarFunction {
            function_reference: anchor(name),
            arguments: args
                .into_iter()
                .map(|a| FunctionArgument {
                    arg_type: Some(function_argument::ArgType::Value(a)),
                })
                .collect(),
            ..Default::default()
        }))
    }

    fn in_list(v: SExpr, options: Vec<SExpr>) -> SExpr {
        e(RexType::SingularOrList(Box::new(SingularOrList {
            value: Some(Box::new(v)),
            options,
        })))
    }

    /// Serialized filter over a base schema with the given top-level names.
    pub(crate) fn bytes(names: &[&str], expr: SExpr) -> Vec<u8> {
        ExtendedExpression {
            extensions: FUNCTIONS
                .iter()
                .enumerate()
                .map(|(i, n)| SimpleExtensionDeclaration {
                    mapping_type: Some(MappingType::ExtensionFunction(ExtensionFunction {
                        function_anchor: i as u32,
                        name: n.to_string(),
                        ..Default::default()
                    })),
                })
                .collect(),
            referred_expr: vec![ExpressionReference {
                expr_type: Some(expression_reference::ExprType::Expression(expr)),
                output_names: vec![],
            }],
            base_schema: Some(NamedStruct {
                names: names.iter().map(|n| n.to_string()).collect(),
                r#struct: None,
            }),
            ..Default::default()
        }
        .encode_to_vec()
    }

    fn schema() -> SchemaRef {
        Arc::new(
            StructType::try_new([
                StructField::nullable("a", DataType::INTEGER),
                StructField::nullable("s", DataType::STRING),
                StructField::nullable("f", DataType::DOUBLE),
                StructField::nullable("l", DataType::LONG),
            ])
            .unwrap(),
        )
    }

    const NAMES: [&str; 4] = ["a", "s", "f", "l"];

    fn lowered(expr: SExpr) -> Option<Pushed> {
        lower(&bytes(&NAMES, expr), &schema()).unwrap()
    }

    fn a_col() -> Expression {
        Expression::column(ColumnName::new(["a"]))
    }

    // ---- Lowering ----------------------------------------------------------------------------

    #[test]
    fn comparisons_lower_to_the_kernel_predicate() {
        let p = lowered(call("gt", vec![col(0), i32_(5)])).unwrap();
        assert_eq!(
            *p.predicate,
            Predicate::gt(a_col(), Expression::literal(5i32))
        );
        assert_eq!(p.conjuncts, 1);
    }

    #[test]
    fn a_literal_on_the_left_is_mirrored() {
        let p = lowered(call("lt", vec![i32_(5), col(0)])).unwrap();
        assert_eq!(
            *p.predicate,
            Predicate::gt(a_col(), Expression::literal(5i32))
        );
    }

    #[test]
    fn literals_take_the_columns_type() {
        // An i32 literal against a long column, and an i64 literal against an int column that fits.
        let p = lowered(call("equal", vec![col(3), i32_(7)])).unwrap();
        assert_eq!(
            *p.predicate,
            Predicate::eq(
                Expression::column(ColumnName::new(["l"])),
                Expression::literal(7i64)
            )
        );
        let p = lowered(call("equal", vec![col(0), lit(LiteralType::I64(7))])).unwrap();
        assert_eq!(
            *p.predicate,
            Predicate::eq(a_col(), Expression::literal(7i32))
        );
        // Out of range for the column: not pushed.
        assert!(lowered(call("equal", vec![col(0), lit(LiteralType::I64(1 << 40))])).is_none());
    }

    #[test]
    fn in_list_is_an_or_of_equalities() {
        let p = lowered(in_list(col(0), vec![i32_(1), i32_(2)])).unwrap();
        assert_eq!(
            *p.predicate,
            Predicate::or_from([
                Predicate::eq(a_col(), Expression::literal(1i32)),
                Predicate::eq(a_col(), Expression::literal(2i32)),
            ])
        );
        assert!(lowered(in_list(col(0), vec![])).is_none());
    }

    #[test]
    fn unsupported_top_level_conjuncts_are_dropped_individually() {
        let f = call("gt", vec![col(0), i32_(5)]);
        let upper = call("equal", vec![call("upper", vec![col(1)]), s_("X")]);
        let p = lowered(call("and", vec![f, upper])).unwrap();
        assert_eq!(p.conjuncts, 1);
        assert_eq!(
            *p.predicate,
            Predicate::gt(a_col(), Expression::literal(5i32))
        );
    }

    #[test]
    fn nothing_unsupported_is_dropped_under_or_or_not() {
        let f = || call("gt", vec![col(0), i32_(5)]);
        let upper = || call("equal", vec![call("upper", vec![col(1)]), s_("X")]);
        // Dropping the unsupported side of an OR would narrow the result.
        assert!(lowered(call("or", vec![f(), upper()])).is_none());
        assert!(lowered(call("not", vec![call("and", vec![f(), upper()])])).is_none());
        // Same inside a conjunct that is otherwise fine.
        let p = lowered(call("and", vec![f(), call("or", vec![f(), upper()])])).unwrap();
        assert_eq!(p.conjuncts, 1);
    }

    #[test]
    fn unsupported_operands_are_not_pushed() {
        // floating point, a column that is not in the schema, nested field, null literal,
        // column against column
        let dbl = lit(LiteralType::Fp64(1.5));
        assert!(lowered(call("gt", vec![col(2), dbl])).is_none());
        let missing = bytes(
            &["a", "s", "f", "l", "part"],
            call("equal", vec![col(4), i32_(1)]),
        );
        assert!(lower(&missing, &schema()).unwrap().is_none());
        assert!(lowered(call("equal", vec![nested_col(0), i32_(1)])).is_none());
        let null = lit(LiteralType::Null(Default::default()));
        assert!(lowered(call("equal", vec![col(0), null])).is_none());
        assert!(lowered(call("equal", vec![col(0), col(3)])).is_none());
        // wrong literal kind for the column
        assert!(lowered(call("equal", vec![col(0), s_("x")])).is_none());
    }

    #[test]
    fn empty_and_malformed_bytes() {
        assert!(lower(&[], &schema()).unwrap().is_none());
        assert!(lower(&[0xff, 0xff, 0xff], &schema()).is_err());
    }

    #[test]
    fn field_references_count_top_level_fields_only() {
        use substrait::proto::r#type::{Kind, Struct as SStruct};
        // base schema: a, b{x, y}, c  => names [a, b, x, y, c]; field 2 is `c`, not `x`.
        let ty = |k| SType { kind: Some(k) };
        let i32t = || ty(Kind::I32(Default::default()));
        let base = substrait::proto::NamedStruct {
            names: ["a", "b", "x", "y", "c"].map(String::from).to_vec(),
            r#struct: Some(SStruct {
                types: vec![
                    i32t(),
                    ty(Kind::Struct(SStruct {
                        types: vec![i32t(), i32t()],
                        ..Default::default()
                    })),
                    i32t(),
                ],
                ..Default::default()
            }),
        };
        assert_eq!(top_level_names(&base).unwrap(), ["a", "b", "c"]);
        // Names that do not add up are refused.
        let mut bad = base.clone();
        bad.names.pop();
        assert!(top_level_names(&bad).is_none());
    }

    #[test]
    fn a_lowered_filter_that_skips_groups_keeps_dv_positions_true() {
        let (dir, meta) = write_file();
        // `a > 5` rules out group 0 (a <= 3), so the first batch read starts at position 4.
        let gt5 = lower(
            &bytes(&["a", "s"], call("gt", vec![col(0), i32_(5)])),
            &schema(),
        )
        .unwrap()
        .unwrap();
        // Deleted: one row in the skipped group (2), and one in each group that is read (7 is the
        // last row of group 1, 13 is the second row of group 3).
        let deleted = [2u64, 7, 13];
        let read = read_positions_with(&meta, Some(gt5.predicate.clone()), Some(&deleted));
        let unfiltered = read_positions_with(&meta, Some(gt5.predicate), None);
        assert!(!unfiltered.is_empty() && !unfiltered.contains(&0));
        // Exactly the deleted rows are gone from what was read, and no other row is.
        let expected: Vec<usize> = unfiltered
            .iter()
            .copied()
            .filter(|p| !deleted.contains(&(*p as u64)))
            .collect();
        assert_eq!(read, expected);
        assert!(
            unfiltered.contains(&7) && unfiltered.contains(&13),
            "{unfiltered:?}"
        );
        assert!(!read.contains(&7) && !read.contains(&13), "{read:?}");
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn only_a_reference_into_the_base_schema_is_a_column() {
        let with_root = |root| {
            let mut c = col(0);
            if let Some(RexType::Selection(fr)) = c.rex_type.as_mut() {
                fr.root_type = root;
            }
            c
        };
        let gt = |c| lowered(call("gt", vec![c, i32_(5)]));
        // Gluten sets no root type; the base schema is spelled out in the tests' own builder.
        assert!(gt(with_root(None)).is_some());
        assert!(gt(with_root(Some(RootType::RootReference(Default::default())))).is_some());
        // An outer reference, or the field of another expression, is not column 0 of this file.
        assert!(
            gt(with_root(Some(
                RootType::OuterReference(Default::default())
            )))
            .is_none()
        );
        assert!(gt(with_root(Some(RootType::Expression(Box::default())))).is_none());
    }

    #[test]
    fn a_collated_string_column_is_not_pushed() {
        let collated = Arc::new(
            StructType::try_new([
                StructField::nullable("a", DataType::INTEGER),
                StructField::nullable("s", DataType::STRING)
                    .with_metadata([("__COLLATIONS", r#"{"s":"SPARK.UTF8_LCASE"}"#)]),
            ])
            .unwrap(),
        );
        let on = |schema: &SchemaRef, c| {
            lower(
                &bytes(&["a", "s"], call("equal", vec![c, s_("ABC")])),
                schema,
            )
            .unwrap()
        };
        assert!(on(&schema(), col(1)).is_some(), "a plain string is pushed");
        assert!(on(&collated, col(1)).is_none(), "a collated string is not");
        // Other columns of the same schema still are.
        let a = lower(
            &bytes(&["a", "s"], call("gt", vec![col(0), i32_(5)])),
            &collated,
        )
        .unwrap();
        assert!(a.is_some());
    }

    #[test]
    fn not_is_lowered_and_keeps_every_matching_row() {
        let (dir, meta) = write_file();
        let gt5 = || call("gt", vec![col(0), i32_(5)]);
        // `not` is a one-argument call; it must resolve to the `not` function, not `not_equal`.
        let p = lowered(call("not", vec![gt5()])).expect("not(a > 5) is pushed");
        assert_eq!(p.conjuncts, 1);
        let pushed = lower(&bytes(&["a", "s"], call("not", vec![gt5()])), &schema())
            .unwrap()
            .unwrap();
        let read = read_positions(&meta, Some(pushed.predicate));
        // Rows with a <= 5 match; a null does not (NOT NULL is NULL).
        for pos in 0..=5 {
            assert!(read.contains(&pos), "row {pos} was dropped: {read:?}");
        }
        std::fs::remove_dir_all(dir).ok();
    }

    // ---- Skipping row groups, against a real file --------------------------------------------

    /// Four rows per row group. `a` and `s` have nulls; a whole group of `a` is null.
    const A: [Option<i32>; 16] = [
        Some(0),
        Some(1),
        Some(2),
        Some(3),
        Some(4),
        Some(5),
        None,
        Some(7),
        None,
        None,
        None,
        None,
        Some(10),
        Some(11),
        Some(12),
        Some(13),
    ];

    fn s_values() -> Vec<Option<String>> {
        (0..16)
            .map(|i| (i % 5 != 4).then(|| ((b'a' + i as u8) as char).to_string()))
            .collect()
    }

    fn write_file() -> (std::path::PathBuf, FileMeta) {
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;
        // One directory per call: tests run in parallel and each removes its own.
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!("delta-cpp-filter-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("f.parquet");
        let batch = RecordBatch::try_from_iter([
            ("a", Arc::new(Int32Array::from(A.to_vec())) as _),
            ("s", Arc::new(StringArray::from(s_values())) as _),
        ])
        .unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(4))
            .build();
        let mut w = ArrowWriter::try_new(
            std::fs::File::create(&path).unwrap(),
            batch.schema(),
            Some(props),
        )
        .unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        let size = std::fs::metadata(&path).unwrap().len();
        let meta = FileMeta {
            location: url::Url::from_file_path(&path).unwrap(),
            last_modified: 0,
            size,
        };
        (dir, meta)
    }

    /// Rows read (as their position in `A`) under `predicate`.
    fn read_positions(meta: &FileMeta, predicate: Option<PredicateRef>) -> Vec<usize> {
        read_positions_with(meta, predicate, None)
    }

    /// The same, with the file's deleted positions applied.
    fn read_positions_with(
        meta: &FileMeta,
        predicate: Option<PredicateRef>,
        deleted: Option<&[u64]>,
    ) -> Vec<usize> {
        let engine = crate::store::engine_for(&meta.location, &BTreeMap::new()).unwrap();
        let schema = Arc::new(
            StructType::try_new([
                StructField::nullable("a", DataType::INTEGER),
                StructField::nullable("s", DataType::STRING),
            ])
            .unwrap(),
        );
        let file = crate::reader::DataFile {
            meta: meta.clone(),
            range: None,
        };
        let reader = crate::reader::open_with(&engine, &file, schema, deleted, predicate).unwrap();
        let mut out = vec![];
        for b in reader {
            let b = b.unwrap();
            let a = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
            let s = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
            for i in 0..a.len() {
                // Identify the row by its values (a is unique when not null; s is unique).
                let pos = (0..16)
                    .find(|p| {
                        A[*p] == (!a.is_null(i)).then(|| a.value(i))
                            && s_values()[*p].as_deref() == (!s.is_null(i)).then(|| s.value(i))
                    })
                    .expect("row from the file");
                out.push(pos);
            }
        }
        out
    }

    type Row = (Option<i32>, Option<String>);

    /// SQL three-valued logic: a row matches only on `Some(true)`.
    fn cmp(a: Option<i32>, f: impl Fn(i32) -> bool) -> Option<bool> {
        a.map(f)
    }

    #[test]
    fn pushed_filters_never_drop_a_matching_row() {
        let (dir, meta) = write_file();
        let all = read_positions(&meta, None);
        assert_eq!(all.len(), 16);

        type Case = (&'static str, SExpr, Box<dyn Fn(&Row) -> Option<bool>>);
        let cases: Vec<Case> = vec![
            (
                "a > 5",
                call("gt", vec![col(0), i32_(5)]),
                Box::new(|r| cmp(r.0, |a| a > 5)),
            ),
            (
                "a = 3",
                call("equal", vec![col(0), i32_(3)]),
                Box::new(|r| cmp(r.0, |a| a == 3)),
            ),
            (
                "a != 3",
                call("not_equal", vec![col(0), i32_(3)]),
                Box::new(|r| cmp(r.0, |a| a != 3)),
            ),
            (
                "5 < a",
                call("lt", vec![i32_(5), col(0)]),
                Box::new(|r| cmp(r.0, |a| a > 5)),
            ),
            (
                "a <= 1",
                call("lte", vec![col(0), i32_(1)]),
                Box::new(|r| cmp(r.0, |a| a <= 1)),
            ),
            (
                "a is null",
                call("is_null", vec![col(0)]),
                Box::new(|r| Some(r.0.is_none())),
            ),
            (
                "a is not null",
                call("is_not_null", vec![col(0)]),
                Box::new(|r| Some(r.0.is_some())),
            ),
            (
                "not(a > 5)",
                call("not", vec![call("gt", vec![col(0), i32_(5)])]),
                Box::new(|r| cmp(r.0, |a| a <= 5)),
            ),
            (
                "a < 2 or a > 12",
                call(
                    "or",
                    vec![
                        call("lt", vec![col(0), i32_(2)]),
                        call("gt", vec![col(0), i32_(12)]),
                    ],
                ),
                Box::new(|r| cmp(r.0, |a| !(2..=12).contains(&a))),
            ),
            (
                "a in (3, 11)",
                in_list(col(0), vec![i32_(3), i32_(11)]),
                Box::new(|r| cmp(r.0, |a| a == 3 || a == 11)),
            ),
            (
                "s = 'f'",
                call("equal", vec![col(1), s_("f")]),
                Box::new(|r| r.1.as_ref().map(|s| s == "f")),
            ),
            (
                "s > 'k'",
                call("gt", vec![col(1), s_("k")]),
                Box::new(|r| r.1.as_ref().map(|s| s.as_str() > "k")),
            ),
            (
                "a > 5 and upper(s) = 'X'",
                call(
                    "and",
                    vec![
                        call("gt", vec![col(0), i32_(5)]),
                        call("equal", vec![call("upper", vec![col(1)]), s_("X")]),
                    ],
                ),
                // The second conjunct is not pushed, so `a > 5` alone bounds the read: it must
                // still return every row `a > 5` allows, whatever `upper(s) = 'X'` says.
                Box::new(|r| cmp(r.0, |a| a > 5)),
            ),
        ];

        let rows: Vec<Row> = (0..16).map(|p| (A[p], s_values()[p].clone())).collect();
        for (name, expr, matches) in cases {
            let pushed = lower(&bytes(&["a", "s"], expr), &schema()).unwrap();
            let read = read_positions(&meta, pushed.map(|p| p.predicate));
            for (pos, row) in rows.iter().enumerate() {
                if matches(row) == Some(true) {
                    assert!(read.contains(&pos), "{name}: row {pos} {row:?} was dropped");
                }
            }
        }

        // And it does skip: `a = 3` can only be in the first row group.
        let eq3 = lower(
            &bytes(&["a", "s"], call("equal", vec![col(0), i32_(3)])),
            &schema(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(read_positions(&meta, Some(eq3.predicate)), [0, 1, 2, 3]);
        // `a > 5` skips group 0 (max 3) and keeps the all-null group only if it cannot rule it out.
        let gt5 = lower(
            &bytes(&["a", "s"], call("gt", vec![col(0), i32_(5)])),
            &schema(),
        )
        .unwrap()
        .unwrap();
        let read = read_positions(&meta, Some(gt5.predicate));
        assert!(!read.contains(&0) && !read.contains(&3), "{read:?}");
        std::fs::remove_dir_all(dir).ok();
    }
}
