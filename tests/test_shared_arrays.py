import numpy as np

from neutral_pipeline.shared_arrays import checksum_array, create_from_array, open_descriptor


def test_shared_array_roundtrip():
    source = np.arange(24, dtype=np.float32).reshape(6, 4)
    owner = create_from_array(source, "blake2b-128")
    opened = open_descriptor(owner.descriptor)
    try:
        np.testing.assert_array_equal(opened.array, source)
        assert checksum_array(opened.array) == owner.descriptor["checksum"]
    finally:
        opened.close()
        owner.close()
        owner.unlink()
