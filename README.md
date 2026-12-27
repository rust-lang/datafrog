# datafrog

Datafrog is a lightweight Datalog engine intended to be embedded in other Rust programs.

Datafrog has no runtime. You supply the initial facts and apply rules until
they stop producing new facts.

For example, which nodes can we reach from node 1, including node 1 itself?
The graph below contains a cycle between 2 and 3 and a disconnected edge
from 4 to 5.

```rust
extern crate datafrog;
use datafrog::{Iteration, Relation};

fn main() {
    let edges = Relation::from_vec(vec![(1, 2), (2, 3), (3, 2), (4, 5)]);
    let mut iteration = Iteration::new();
    let reachable = iteration.variable::<(u32, u32)>("reachable");

    // Store (node, origin) so we can join on the first field of each pair.
    reachable.insert(vec![(1, 1)].into());
    while iteration.changed() {
        reachable.from_join(&reachable, &edges, |_node, &origin, &next| (next, origin));
    }

    let result = reachable.complete();
    assert_eq!(result.elements, vec![(1, 1), (2, 1), (3, 1)]);
}
```

The edges stay fixed in a `Relation`. The `reachable` variable grows as the
join follows each edge. Visiting node 2 again adds no new pair, so the loop
stops. `complete()` returns a `Relation` whose `elements` are sorted and unique.

## Running the examples

To run [`graspan1`](examples/graspan1.rs) on the same graph, save these
lines in `graph.txt`. Each line contains a source, a destination and a tag.
Use `n` for an initial reachability fact and `e` for an edge.

```text
1 1 n
1 2 e
2 3 e
3 2 e
4 5 e
```

Run `cargo run --example graspan1 -- graph.txt` from the repository root.
The final line should report `nodes_final: 3`.

[`borrow_check`](examples/borrow_check.rs) illustrates how to express
borrow-checking rules. It starts with empty relations and produces no output.

If you'd like to read more about how it works, check out [this blog post](https://github.com/frankmcsherry/blog/blob/master/posts/2018-05-19.md).

## Authorship

Datafrog was initially developed by [Frank McSherry][fmc] and was
later transferred to the rust-lang-nursery organization. Thanks Frank!

[fmc]: https://github.com/frankmcsherry
