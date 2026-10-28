import pytest

from is_wire.core import Message

image_pb2 = pytest.importorskip("is_msgs.image_pb2")


def test_current_is_msgs_image_round_trip_preserves_encoded_bytes():
    image = image_pb2.Image(data=b"\xff\xd8encoded-jpeg\xff\xd9")

    decoded = Message(image).unpack(image_pb2.Image)

    assert decoded == image
    assert decoded.data == image.data


def test_stamped_image_and_ros_point_cloud_cross_repository_round_trip():
    if "header" not in image_pb2.Image.DESCRIPTOR.fields_by_name:
        pytest.skip("legacy is-msgs has no additive sensor fields")
    from is_msgs.common_pb2 import Header
    from is_msgs.robot_pb2 import POINT_FIELD_FLOAT32, PointCloud, PointField

    image = image_pb2.Image(data=b"\xff\xd8\xff\xd9", sequence=2**64 - 1,
                           header=Header(frame_id="câmera-日本"))
    image.header.stamp.FromNanoseconds(1_700_000_000_123_456_789)
    assert Message(image).unpack(image_pb2.Image) == image
    cloud = PointCloud(height=1, width=1, point_step=16, row_step=16,
                       fields=[PointField(name="x", datatype=POINT_FIELD_FLOAT32, count=1)],
                       data=bytes(range(16)))
    assert Message(cloud).unpack(PointCloud) == cloud
