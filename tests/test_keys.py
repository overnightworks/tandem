import pytest

from tandem.keys import checked_segment


@pytest.mark.parametrize("key_prefix", ["a:b", "", "Upper", "-lead", "a b", "a\n"])
def test_checked_segment_refuses_a_value_that_is_not_one_segment(key_prefix: str):
    """Spec: WAKE-2."""
    with pytest.raises(ValueError, match="prefix_of_the_host"):
        checked_segment(key_prefix, argument="prefix_of_the_host")
