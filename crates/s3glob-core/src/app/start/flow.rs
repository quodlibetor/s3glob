//! Which fields share a row.

use super::fields::Field;

/// The rows of the open options, each its fields in order, in an app that is
/// `whole` wide and needs `width` for a field with the gap before it. The name
/// of the options counts with [`Field::Endpoint`].
///
/// All of them are on one row, if they fit. Else the store's two are together
/// on the first and the rest on the second. Else a field goes on the row while
/// it fits. One that no row has room for is alone on its own.
pub fn flow(whole: usize, width: impl Fn(Field) -> usize) -> Vec<Vec<Field>> {
    let fits = |row: &[Field]| row.iter().map(|field| width(*field)).sum::<usize>() <= whole;
    let (store, rest) = Field::ALL.split_at(2);
    if fits(&Field::ALL) {
        return vec![Field::ALL.to_vec()];
    }
    if fits(store) && fits(rest) {
        return vec![store.to_vec(), rest.to_vec()];
    }
    let mut rows: Vec<Vec<Field>> = Vec::new();
    for field in Field::ALL {
        if let Some(row) = rows.last_mut() {
            row.push(field);
            if fits(row) {
                continue;
            }
            row.pop();
        }
        rows.push(vec![field]);
    }
    rows
}

/// The least that the endpoint's box has of a row that is `whole` wide, where
/// `twenty` is the width of a box for twenty characters. It takes what its row
/// has left, too.
pub fn least_endpoint(whole: usize, twenty: usize) -> usize {
    (whole * 3 / 10).max(twenty)
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    proptest! {
        /// Whatever the widths, each field is there once and in order, and no
        /// row is wider than there is room for, but for one of a lone field.
        /// Nor are there more rows than putting each where it first fits gives.
        #[test]
        fn prop_the_fields_flow(
            whole in 0_usize..120,
            widths in proptest::array::uniform::<_, { Field::ALL.len() }>(0_usize..60),
        ) {
            let width = |field: Field| {
                let at = Field::ALL.iter().position(|it| *it == field).unwrap();
                widths[at]
            };
            let rows = flow(whole, width);
            prop_assert_eq!(rows.concat(), Field::ALL.to_vec());
            for row in &rows {
                let wide: usize = row.iter().map(|field| width(*field)).sum();
                prop_assert!(row.len() == 1 || wide <= whole, "{:?}", rows);
            }
            let (mut count, mut used) = (0, whole + 1);
            for each in widths {
                used += each;
                if count == 0 || used > whole {
                    (count, used) = (count + 1, each);
                }
            }
            prop_assert!(rows.len() <= count, "{:?}", rows);
        }
    }
}
