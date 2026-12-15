/*
 * SPDX-FileCopyrightText: 2025 Davide Cologni
 * SPDX-FileCopyrightText: 2025 Tommaso Fontana
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

use std::ops::{Index, IndexMut};

/// A generic dense matrix stored as a flat Vec in row-major order.
/// `cols` is the number of columns; the number of rows equals data.len() / cols.
#[derive(Debug, Clone)]
pub(crate) struct Matrix<T> {
    data: Vec<T>,
    cols: usize,
}

impl<T: Clone + Default> Matrix<T> {
    /// Creates a new n x m matrix with all elements set to T::default()
    /// Guaranteed to be contiguous in memory.
    pub(crate) fn new(rows: usize, cols: usize) -> Self {
        let len = rows * cols;
        let data = vec![T::default(); len];
        Matrix { data, cols }
    }
}

impl<T> Index<(usize, usize)> for Matrix<T> {
    type Output = T;

    fn index(&self, index: (usize, usize)) -> &Self::Output {
        let (row, col) = index;
        debug_assert!(
            col < self.cols,
            "column index out of bounds: the matrix has {} columns but the column index is {}",
            self.cols,
            col
        );
        &self.data[row * self.cols + col]
    }
}

impl<T> IndexMut<(usize, usize)> for Matrix<T> {
    fn index_mut(&mut self, index: (usize, usize)) -> &mut Self::Output {
        let (row, col) = index;
        debug_assert!(
            col < self.cols,
            "column index out of bounds: the matrix has {} columns but the column index is {}",
            self.cols,
            col
        );
        &mut self.data[row * self.cols + col]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_matrix() {
        let mut m = Matrix::<i32>::new(3, 4);
        m[(1, 2)] = 42;
        m[(2, 3)] = -7;
        assert_eq!(m[(1, 2)], 42);
        assert_eq!(m[(2, 3)], -7);
        // Other cells unchanged
        assert_eq!(m[(0, 0)], 0);
        assert_eq!(m[(2, 0)], 0);
    }
}
