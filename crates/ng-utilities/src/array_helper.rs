use std::collections::HashSet;
use std::fmt::Display;
use std::hash::Hash;

use indexmap::IndexMap;

/// Typed representation of a list that may contain nested lists.
#[derive(Clone, Debug, PartialEq)]
pub enum ArrayEntry<T> {
    Scalar(T),
    List(Vec<ArrayEntry<T>>),
}

/// Removes duplicates while preserving first-occurrence order.
pub fn distinct<T: Clone + PartialEq>(values: &[T]) -> Vec<T> {
    let mut result = Vec::new();
    for value in values {
        if !result.contains(value) {
            result.push(value.clone());
        }
    }
    result
}

/// Removes duplicates by key while preserving first-occurrence order.
pub fn distinct_by<T: Clone, K: Eq + Hash>(
    values: &[T],
    mut key: impl FnMut(&T) -> K,
) -> Vec<T> {
    let mut seen = HashSet::new();
    let mut result = Vec::new();
    for value in values {
        if seen.insert(key(value)) {
            result.push(value.clone());
        }
    }
    result
}

/// Elements present in `values` but not in `another` using equality.
pub fn difference<T: Clone + PartialEq>(values: &[T], another: &[T]) -> Vec<T> {
    if another.is_empty() {
        return values.to_vec();
    }
    values
        .iter()
        .filter(|value| !another.contains(value))
        .cloned()
        .collect()
}

/// Elements present in `values` but not in `another` using a key comparator.
pub fn difference_by<T: Clone, K: Eq + Hash>(
    values: &[T],
    another: &[T],
    mut key: impl FnMut(&T) -> K,
) -> Vec<T> {
    if another.is_empty() {
        return values.to_vec();
    }
    let excluded: HashSet<K> = another.iter().map(&mut key).collect();
    values
        .iter()
        .filter(|value| !excluded.contains(&key(value)))
        .cloned()
        .collect()
}

/// Groups values by key preserving key insertion order and per-group order.
pub fn group_by<T: Clone, K: Eq + Hash>(
    values: &[T],
    mut key: impl FnMut(&T) -> K,
) -> IndexMap<K, Vec<T>> {
    let mut groups: IndexMap<K, Vec<T>> = IndexMap::new();
    for value in values {
        groups.entry(key(value)).or_default().push(value.clone());
    }
    groups
}

/// Builds an insertion-ordered map; later duplicate keys overwrite earlier values.
pub fn to_map<T, K: Eq + Hash, V>(
    values: &[T],
    mut key: impl FnMut(&T) -> K,
    mut value: impl FnMut(&T) -> V,
) -> IndexMap<K, V> {
    let mut map = IndexMap::new();
    for item in values {
        map.insert(key(item), value(item));
    }
    map
}

/// Joins non-`None` values with `separator`, converting each with `Display`.
pub fn join_non_none<T: Display>(values: &[Option<T>], separator: &str) -> String {
    values
        .iter()
        .filter_map(|value| value.as_ref().map(ToString::to_string))
        .collect::<Vec<_>>()
        .join(separator)
}

/// Folds values with an optional seed. Without a seed the first value is the accumulator;
/// an empty list returns the seed.
pub fn reduce<T: Clone>(
    values: &[T],
    mut func: impl FnMut(T, &T) -> T,
    accumulator: Option<T>,
) -> Option<T> {
    if values.is_empty() {
        return accumulator;
    }
    let (mut acc, rest): (T, &[T]) = match accumulator {
        Some(seed) => (seed, values),
        None => (values[0].clone(), &values[1..]),
    };
    for value in rest {
        acc = func(acc, value);
    }
    Some(acc)
}

/// Returns the first `Some` result produced by `find`.
pub fn first_mapped<T, U>(values: &[T], mut find: impl FnMut(&T) -> Option<U>) -> Option<U> {
    for value in values {
        if let Some(found) = find(value) {
            return Some(found);
        }
    }
    None
}

/// Flattens nested lists for `level` passes; level <= 1 performs one pass (matching upstream).
pub fn flatten<T: Clone>(entries: &[ArrayEntry<T>], level: usize) -> Vec<ArrayEntry<T>> {
    let mut result = Vec::new();
    for entry in entries {
        match entry {
            ArrayEntry::Scalar(value) => result.push(ArrayEntry::Scalar(value.clone())),
            ArrayEntry::List(children) => result.extend(children.iter().cloned()),
        }
    }
    if level <= 1 {
        result
    } else {
        flatten(&result, level - 1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinct_helpers_preserve_first_occurrence() {
        let values = vec![3, 1, 3, 2, 1];
        assert_eq!(distinct(&values), vec![3, 1, 2]);
        assert_eq!(distinct::<i32>(&[]), Vec::<i32>::new());

        let str_values = vec!["a", "bb", "c", "dd"];
        assert_eq!(distinct_by(&str_values, len_key), vec!["a", "bb"]);
        assert_eq!(distinct_by(&str_values[..1], len_key), vec!["a"]);
    }

    fn first_byte(value: &&str) -> u8 {
        value.as_bytes()[0]
    }

    fn len_key(value: &&str) -> usize {
        value.len()
    }

    fn find_greater_than_one(value: &i32) -> Option<i32> {
        (*value > 1).then_some(value * 10)
    }

    fn add(acc: i32, value: &i32) -> i32 {
        acc + *value
    }

    #[test]
    fn difference_helpers_handle_empty_and_matching_values() {
        let values = vec![1, 2, 3, 2];
        assert_eq!(difference(&values, &[]), values);
        assert_eq!(difference(&values, &[2]), vec![1, 3]);
        assert_eq!(difference(&values, &[1, 2, 3]), Vec::<i32>::new());

        let words = vec!["apple", "banana", "avocado"];
        assert_eq!(difference_by(&words, &[], first_byte), words);
        assert_eq!(
            difference_by(&words, &["apricot"], first_byte),
            vec!["banana"]
        );
        assert_eq!(
            difference_by(&words, &["apple", "banana", "avocado"], first_byte),
            Vec::<&str>::new()
        );
    }

    #[test]
    fn group_by_to_map_join_and_reduce_cover_upstream_behavior() {
        let values = vec![1, 2, 3, 4, 5];
        let groups = group_by(&values, |value| value % 2);
        assert_eq!(groups.get(&1), Some(&vec![1, 3, 5]));
        assert_eq!(groups.get(&0), Some(&vec![2, 4]));
        assert_eq!(groups.keys().copied().collect::<Vec<_>>(), vec![1, 0]);

        let mapped = to_map(
            &["a", "bb", "a"],
            |value| value.to_string(),
            |value| value.len(),
        );
        assert_eq!(mapped.get("a"), Some(&1));
        assert_eq!(mapped.get("bb"), Some(&2));
        assert_eq!(mapped.len(), 2);

        let joined = join_non_none(&[Some("a"), None, Some("b")], ",");
        assert_eq!(joined, "a,b");
        assert_eq!(join_non_none::<&str>(&[None], ","), "");

        let sum = reduce(&[1, 2, 3], add, None);
        assert_eq!(sum, Some(6));
        let seeded = reduce(&[1, 2, 3], add, Some(10));
        assert_eq!(seeded, Some(16));
        assert_eq!(reduce(&[] as &[i32], add, None), None);
        assert_eq!(reduce(&[] as &[i32], add, Some(5)), Some(5));
        assert_eq!(reduce(&[1], add, None), Some(1));
    }

    #[test]
    fn first_mapped_and_flatten_cover_levels_and_nesting() {
        let values = vec![1, 2, 3];
        assert_eq!(first_mapped(&values, find_greater_than_one), Some(20));
        assert_eq!(first_mapped(&[1], find_greater_than_one), None);

        let nested = vec![
            ArrayEntry::Scalar(1),
            ArrayEntry::List(vec![
                ArrayEntry::Scalar(2),
                ArrayEntry::List(vec![ArrayEntry::Scalar(3)]),
            ]),
        ];
        assert_eq!(
            flatten(&nested, 0),
            vec![
                ArrayEntry::Scalar(1),
                ArrayEntry::Scalar(2),
                ArrayEntry::List(vec![ArrayEntry::Scalar(3)]),
            ]
        );
        assert_eq!(
            flatten(&nested, 1),
            vec![
                ArrayEntry::Scalar(1),
                ArrayEntry::Scalar(2),
                ArrayEntry::List(vec![ArrayEntry::Scalar(3)]),
            ]
        );
        assert_eq!(
            flatten(&nested, 2),
            vec![
                ArrayEntry::Scalar(1),
                ArrayEntry::Scalar(2),
                ArrayEntry::Scalar(3),
            ]
        );
        assert_eq!(flatten::<i32>(&[], 1), Vec::new());
    }
}
