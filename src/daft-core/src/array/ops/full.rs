use std::{iter::repeat_n, sync::Arc};

use arrow::buffer::OffsetBuffer;
use common_error::DaftResult;
#[cfg(feature = "python")]
use pyo3::Python;

#[cfg(feature = "python")]
use crate::prelude::PythonArray;
use crate::{
    array::{DataArray, FixedSizeListArray, ListArray, StructArray, UnionArray},
    datatypes::{
        DaftDataType, DaftLogicalType, DaftPhysicalType, DataType, Field, logical::LogicalArray,
    },
    series::Series,
};

pub trait FullNull {
    fn full_null(name: &str, dtype: &DataType, length: usize) -> Self;
    fn empty(name: &str, dtype: &DataType) -> Self;
}

/// The Arrow type of the array a DataArray holds. An extension type has no Arrow type of its own:
/// its array holds the storage type, as `DataArray::from_arrow` expects.
fn storage_arrow_dtype(dtype: &DataType) -> DaftResult<arrow::datatypes::DataType> {
    match dtype {
        DataType::Extension(_, storage, _) => storage.to_arrow(),
        dtype => dtype.to_arrow(),
    }
}

impl<T> FullNull for DataArray<T>
where
    T: DaftPhysicalType,
{
    /// Creates a DataArray<T> of size `length` that is filled with all nulls.
    fn full_null(name: &str, dtype: &DataType, length: usize) -> Self {
        assert!(
            !(dtype != &T::get_dtype() && !matches!(T::get_dtype(), DataType::Unknown)),
            "Cannot create DataArray from dtype: {dtype} with physical type: {}",
            T::get_dtype()
        );

        let arrow_dtype = storage_arrow_dtype(dtype);
        match arrow_dtype {
            Ok(arrow_dtype) => Self::from_arrow(
                Arc::new(Field::new(name.to_string(), dtype.clone())),
                arrow::array::new_null_array(&arrow_dtype, length),
            )
            .unwrap(),
            Err(e) => panic!("Cannot create DataArray from non-arrow dtype: {e}"),
        }
    }

    fn empty(name: &str, dtype: &DataType) -> Self {
        let arrow_dtype = storage_arrow_dtype(dtype);
        match arrow_dtype {
            Ok(arrow_dtype) => Self::from_arrow(
                Arc::new(Field::new(name.to_string(), dtype.clone())),
                arrow::array::new_empty_array(&arrow_dtype),
            )
            .unwrap(),
            Err(e) => panic!("Cannot create DataArray from non-arrow dtype: {e}"),
        }
    }
}

impl<L: DaftLogicalType> FullNull for LogicalArray<L>
where
    <L::PhysicalType as DaftDataType>::ArrayType: FullNull,
{
    fn full_null(name: &str, dtype: &DataType, length: usize) -> Self {
        let physical = <L::PhysicalType as DaftDataType>::ArrayType::full_null(
            name,
            &dtype.to_physical(),
            length,
        );
        Self::new(Field::new(name, dtype.clone()), physical)
    }

    fn empty(field_name: &str, dtype: &DataType) -> Self {
        let physical =
            <L::PhysicalType as DaftDataType>::ArrayType::empty(field_name, &dtype.to_physical());
        let field = Field::new(field_name, dtype.clone());
        Self::new(field, physical)
    }
}

impl FullNull for FixedSizeListArray {
    fn full_null(name: &str, dtype: &DataType, length: usize) -> Self {
        let nulls = arrow::buffer::NullBuffer::from_iter(repeat_n(false, length));

        match dtype {
            DataType::FixedSizeList(child_dtype, size) => {
                let flat_child = Series::full_null("item", child_dtype, length * size);
                Self::new(Field::new(name, dtype.clone()), flat_child, Some(nulls))
            }
            _ => panic!(
                "Cannot create FixedSizeListArray::full_null from datatype: {}",
                dtype
            ),
        }
    }

    fn empty(name: &str, dtype: &DataType) -> Self {
        match dtype {
            DataType::FixedSizeList(child_dtype, _) => {
                let field = Field::new(name, dtype.clone());
                let empty_child = Series::empty("item", child_dtype.as_ref());
                Self::new(field, empty_child, None)
            }
            _ => panic!(
                "Cannot create empty FixedSizeListArray with dtype: {}",
                dtype
            ),
        }
    }
}

impl FullNull for ListArray {
    fn full_null(name: &str, dtype: &DataType, length: usize) -> Self {
        let nulls = arrow::buffer::NullBuffer::from_iter(repeat_n(false, length));

        match dtype {
            DataType::List(child_dtype) => {
                let empty_flat_child = Series::empty("list", child_dtype.as_ref());
                Self::new(
                    Field::new(name, dtype.clone()),
                    empty_flat_child,
                    OffsetBuffer::new_zeroed(length),
                    Some(nulls),
                )
            }
            _ => panic!(
                "Cannot create ListArray::full_null from datatype: {}",
                dtype
            ),
        }
    }

    fn empty(name: &str, dtype: &DataType) -> Self {
        match dtype {
            DataType::List(child_dtype) => {
                let field = Field::new(name, dtype.clone());
                let empty_child = Series::empty("list", child_dtype.as_ref());
                Self::new(field, empty_child, OffsetBuffer::default(), None)
            }
            _ => panic!("Cannot create empty ListArray with dtype: {}", dtype),
        }
    }
}

impl FullNull for StructArray {
    fn full_null(name: &str, dtype: &DataType, length: usize) -> Self {
        let nulls = arrow::buffer::NullBuffer::from_iter(repeat_n(false, length));
        match dtype {
            DataType::Struct(children) => {
                let field = Field::new(name, dtype.clone());
                let empty_children = children
                    .iter()
                    .map(|f| Series::full_null(f.name.as_ref(), &f.dtype, length))
                    .collect::<Vec<_>>();
                Self::new(field, empty_children, Some(nulls))
            }
            _ => panic!("Cannot create empty StructArray with dtype: {}", dtype),
        }
    }

    fn empty(name: &str, dtype: &DataType) -> Self {
        match dtype {
            DataType::Struct(children) => {
                let field = Field::new(name, dtype.clone());
                let empty_children = children
                    .iter()
                    .map(|f| Series::empty(f.name.as_ref(), &f.dtype))
                    .collect::<Vec<_>>();
                Self::new(field, empty_children, None)
            }
            _ => panic!("Cannot create empty StructArray with dtype: {}", dtype),
        }
    }
}

impl FullNull for UnionArray {
    fn full_null(name: &str, dtype: &DataType, length: usize) -> Self {
        match dtype {
            DataType::Union(fields, type_ids, mode) => {
                let field = Field::new(name, dtype.clone());
                let empty_children = fields
                    .iter()
                    .map(|f| Series::full_null(f.name.as_ref(), &f.dtype, length))
                    .collect::<Vec<_>>();

                let offsets = if mode.is_dense() {
                    Some(vec![0i32; length])
                } else {
                    None
                };

                let null_id = type_ids[0];
                let types = vec![null_id; length];

                Self::new(field, types, empty_children, offsets)
            }
            _ => panic!("Cannot create empty UnionArray with dtype: {}", dtype),
        }
    }

    fn empty(name: &str, dtype: &DataType) -> Self {
        match dtype {
            DataType::Union(fields, _, mode) => {
                let field = Field::new(name, dtype.clone());
                let empty_children = fields
                    .iter()
                    .map(|f| Series::empty(f.name.as_ref(), &f.dtype))
                    .collect::<Vec<_>>();

                let offsets = if mode.is_dense() { Some(vec![]) } else { None };

                Self::new(field, vec![], empty_children, offsets)
            }
            _ => panic!("Cannot create empty UnionArray with dtype: {}", dtype),
        }
    }
}

#[cfg(feature = "python")]
impl FullNull for PythonArray {
    fn full_null(name: &str, dtype: &DataType, length: usize) -> Self {
        let pynone = Arc::new(Python::attach(|py: Python| py.None()));
        let values = vec![pynone; length];

        let validity = arrow::buffer::NullBuffer::new_null(length);

        let field = Arc::new(Field::new(name, dtype.clone()));
        Self::new(field, values.into(), Some(validity))
    }

    fn empty(name: &str, dtype: &DataType) -> Self {
        let field = Arc::new(Field::new(name, dtype.clone()));
        Self::new(field, Vec::new().into(), None)
    }
}

#[cfg(test)]
mod tests {
    use common_error::DaftResult;

    use crate::{
        array::{FixedSizeListArray, StructArray, ops::full::FullNull},
        datatypes::{DataType, ExtensionArray, Field},
        series::Series,
    };

    fn extension_dtype() -> DataType {
        DataType::Extension(
            "test.payload".to_string(),
            Box::new(DataType::Struct(vec![
                Field::new("data", DataType::Binary),
                Field::new("uri", DataType::Utf8),
            ])),
            None,
        )
    }

    #[test]
    fn create_extension_empty() {
        let arr = ExtensionArray::empty("foo", &extension_dtype());
        assert_eq!(arr.len(), 0);
        assert_eq!(arr.data_type(), &extension_dtype());
        assert_eq!(Series::empty("foo", &extension_dtype()).len(), 0);
    }

    #[test]
    fn create_extension_full_null() {
        let arr = ExtensionArray::full_null("foo", &extension_dtype(), 3);
        assert_eq!(arr.len(), 3);
        assert_eq!(arr.data_type(), &extension_dtype());
        assert_eq!(arr.null_count(), 3);
    }

    #[test]
    fn create_fixed_size_list_full_null() -> DaftResult<()> {
        let arr = FixedSizeListArray::full_null(
            "foo",
            &DataType::FixedSizeList(Box::new(DataType::Int64), 3),
            3,
        );
        assert_eq!(arr.len(), 3);
        assert!(!arr.is_valid(0));
        assert!(!arr.is_valid(1));
        assert!(!arr.is_valid(2));
        Ok(())
    }

    #[test]
    fn create_struct_full_null() -> DaftResult<()> {
        let arr = StructArray::full_null(
            "foo",
            &DataType::Struct(vec![Field::new("bar", DataType::Int64)]),
            3,
        );
        assert_eq!(arr.len(), 3);
        assert!(!arr.is_valid(0));
        assert!(!arr.is_valid(1));
        assert!(!arr.is_valid(2));
        Ok(())
    }

    #[test]
    fn create_fixed_size_list_full_null_empty() -> DaftResult<()> {
        let arr = FixedSizeListArray::full_null(
            "foo",
            &DataType::FixedSizeList(Box::new(DataType::Int64), 3),
            0,
        );
        assert_eq!(arr.len(), 0);
        Ok(())
    }

    #[test]
    fn create_struct_full_null_empty() -> DaftResult<()> {
        let arr = StructArray::full_null(
            "foo",
            &DataType::Struct(vec![Field::new("bar", DataType::Int64)]),
            0,
        );
        assert_eq!(arr.len(), 0);
        Ok(())
    }

    #[test]
    fn create_fixed_size_list_empty() -> DaftResult<()> {
        let arr = FixedSizeListArray::empty(
            "foo",
            &DataType::FixedSizeList(Box::new(DataType::Int64), 3),
        );
        assert_eq!(arr.len(), 0);
        Ok(())
    }

    #[test]
    fn create_struct_empty() -> DaftResult<()> {
        let arr = StructArray::empty(
            "foo",
            &DataType::Struct(vec![Field::new("bar", DataType::Int64)]),
        );
        assert_eq!(arr.len(), 0);
        Ok(())
    }
}
