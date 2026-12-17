"""A link that leads back to itself gives a clear error, on every Python version."""

import pytest

from seeknal.utils.path_security import refuse_links_out


def test_links_that_point_at_each_other_are_refused(tmp_path):
    (tmp_path / "a").symlink_to(tmp_path / "b")
    (tmp_path / "b").symlink_to(tmp_path / "a")

    with pytest.raises(ValueError):
        refuse_links_out(tmp_path, tmp_path)
