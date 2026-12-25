use super::*;

/// A key, or a scope, that is not `Clone`.
#[derive(Debug, PartialEq, Eq)]
struct Name(u64);

#[test]
fn a_new_address_has_no_scope_and_does_not_end_its_stream() {
  let address = Address::<Name, Name>::new(Name(1));
  assert_eq!(*address.key, Name(1));
  assert_eq!(address.scope, None);
  assert!(!address.ends);
}

#[test]
fn under_names_the_scope_of_its_stream() {
  let address = Address::new(Name(1)).under(Name(2)).under(Name(3));
  assert_eq!(*address.key, Name(1));
  assert_eq!(address.scope.as_deref(), Some(&Name(3)));
  assert!(!address.ends);
}

#[test]
fn ending_says_that_the_item_ends_its_stream() {
  let address = Address::new(Name(1)).under(Name(2)).ending();
  assert_eq!(*address.key, Name(1));
  assert_eq!(address.scope.as_deref(), Some(&Name(2)));
  assert!(address.ends);
}

#[test]
fn a_clone_shares_its_key() {
  let address = Address::new(Name(1)).under(Name(2)).ending();
  let clone = address.clone();
  assert!(Arc::ptr_eq(&address.key, &clone.key));
  let (Some(scope), Some(cloned)) = (&address.scope, &clone.scope) else {
    panic!("a clone keeps its scope");
  };
  assert!(Arc::ptr_eq(scope, cloned));
  assert!(clone.ends);
}
