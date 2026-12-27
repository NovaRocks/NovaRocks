// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! AVL tree in entry order. Each rotation repairs both the height and the
//! ticket sum, so a draw never has to materialize an array of the candidates.
use std::cmp::Ordering;

type Link<T> = Option<Box<Node<T>>>;

pub(super) struct Tickets<T>(Link<T>);

struct Node<T> {
    order: u128,
    value: T,
    weight: u128,
    total: u128,
    height: i32,
    left: Link<T>,
    right: Link<T>,
}

fn total<T>(link: &Link<T>) -> u128 {
    link.as_ref().map_or(0, |node| node.total)
}

fn height<T>(link: &Link<T>) -> i32 {
    link.as_ref().map_or(0, |node| node.height)
}

impl<T: Copy> Tickets<T> {
    pub(super) fn new() -> Self {
        Self(None)
    }

    pub(super) fn total(&self) -> u128 {
        total(&self.0)
    }

    pub(super) fn select(&self, mut ticket: u128) -> T {
        let mut link = &self.0;
        loop {
            let node = link.as_ref().expect("ticket must be below the total");
            let left = total(&node.left);
            if ticket < left {
                link = &node.left;
            } else if ticket < left + node.weight {
                return node.value;
            } else {
                ticket -= left + node.weight;
                link = &node.right;
            }
        }
    }

    pub(super) fn put(&mut self, order: u128, value: T, weight: u128) {
        self.0 = Some(Node::put(self.0.take(), order, value, weight));
    }

    pub(super) fn remove(&mut self, order: u128) {
        self.0 = self.0.take().expect("indexed ticket").remove(order);
    }
}

impl<T: Copy> Node<T> {
    fn refresh(&mut self) {
        self.height = 1 + height(&self.left).max(height(&self.right));
        self.total = total(&self.left) + self.weight + total(&self.right);
    }

    fn skew(&self) -> i32 {
        height(&self.left) - height(&self.right)
    }

    fn rotate_left(mut self: Box<Self>) -> Box<Self> {
        let mut pivot = self.right.take().unwrap();
        self.right = pivot.left.take();
        self.refresh();
        pivot.left = Some(self);
        pivot.refresh();
        pivot
    }

    fn rotate_right(mut self: Box<Self>) -> Box<Self> {
        let mut pivot = self.left.take().unwrap();
        self.left = pivot.right.take();
        self.refresh();
        pivot.right = Some(self);
        pivot.refresh();
        pivot
    }

    fn balance(mut self: Box<Self>) -> Box<Self> {
        self.refresh();
        if self.skew() > 1 {
            if self.left.as_ref().unwrap().skew() < 0 {
                self.left = self.left.map(Self::rotate_left);
            }
            self.rotate_right()
        } else if self.skew() < -1 {
            if self.right.as_ref().unwrap().skew() > 0 {
                self.right = self.right.map(Self::rotate_right);
            }
            self.rotate_left()
        } else {
            self
        }
    }

    fn put(link: Link<T>, order: u128, value: T, weight: u128) -> Box<Self> {
        let Some(mut node) = link else {
            return Box::new(Self {
                order,
                value,
                weight,
                total: weight,
                height: 1,
                left: None,
                right: None,
            });
        };
        match order.cmp(&node.order) {
            Ordering::Less => node.left = Some(Self::put(node.left.take(), order, value, weight)),
            Ordering::Greater => {
                node.right = Some(Self::put(node.right.take(), order, value, weight))
            }
            Ordering::Equal => {
                node.value = value;
                node.weight = weight;
            }
        }
        node.balance()
    }

    fn remove(mut self: Box<Self>, order: u128) -> Link<T> {
        match order.cmp(&self.order) {
            Ordering::Less => self.left = self.left.take().unwrap().remove(order),
            Ordering::Greater => self.right = self.right.take().unwrap().remove(order),
            Ordering::Equal => {
                if self.left.is_none() {
                    return self.right;
                }
                let Some(right) = self.right.take() else {
                    return self.left;
                };
                let mut next = &right;
                while let Some(left) = &next.left {
                    next = left;
                }
                self.order = next.order;
                self.value = next.value;
                self.weight = next.weight;
                self.right = right.remove(self.order);
            }
        }
        Some(self.balance())
    }
}

#[cfg(test)]
mod tests;
