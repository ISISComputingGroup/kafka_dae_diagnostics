import time
from unittest.mock import MagicMock

import pytest
from confluent_kafka import Message
from confluent_kafka.cimpl import KafkaError
from streaming_data_types import (
    serialise_6s4t,
    serialise_ev44,
    serialise_pl72,
    serialise_pu00,
    serialise_vc00,
)
from streaming_data_types.run_start_pl72 import DetectorSpectrumMap

from kafka_dae_diagnostics.data import Data, FrameMetaData
from kafka_dae_diagnostics.kafka.handlers import (
    NonEmptyMessage,
    extract_schema,
    handle_6s4t,
    handle_ev44,
    handle_event_topic_messages,
    handle_pl72,
    handle_pu00,
    handle_run_info_messages,
    handle_veto_config_messages,
    handle_veto_config_msg,
)

FRAME_METADATA = serialise_pu00(
    source_name="",
    message_id=0,
    timestamp_ns=1_234_000_000_000,
    proton_charge=1.23456,
    period_number=0,
    vetos=0,
)

ONE_EVENT = serialise_ev44(
    source_name="",
    message_id=0,
    reference_time=[1_234_000_000_000],
    reference_time_index=[0],
    pixel_id=[0],
    time_of_flight=[0],
)

RUN_START = serialise_pl72(
    job_id="a job id",
    filename="a file name",
    start_time=1234 * 1_000,
    run_name="a really nice run",
    instrument_name="GREAT_INSTRUMENT",
    detector_spectrum_map=DetectorSpectrumMap(detector_ids=[0], spectrum_numbers=[0], n_spectra=1),
)

RUN_START_13_PERIODS = serialise_pl72(
    job_id="a job id",
    filename="a file name",
    start_time=1234 * 1_000,
    run_name="a really nice run",
    instrument_name="GREAT_INSTRUMENT",
    detector_spectrum_map=DetectorSpectrumMap(detector_ids=[0], spectrum_numbers=[0], n_spectra=1),
    n_periods=13,
)

RUN_START_NO_SPECMAP = serialise_pl72(
    job_id="a job id",
    filename="a file name",
    start_time=1234 * 1_000,
    run_name="a really nice run",
    instrument_name="GREAT_INSTRUMENT",
)

RUN_STOP = serialise_6s4t(job_id="a job id", run_name="a really nice run", stop_time=1234 * 1_000)

INVALID_MSG = b"\0\0\0\0\0\0\0\0"


def make_message(b: bytes | None, partition: int = 0) -> Message:
    ret = MagicMock(spec=Message)
    ret.value.return_value = b
    ret.error.return_value = None
    ret.partition.return_value = partition
    return ret


def error_message() -> Message:
    error = MagicMock(spec=KafkaError)
    error.code.return_value = -123456

    ret = MagicMock(spec=Message)
    ret.error.return_value = error
    ret.value.return_value = None
    ret.partition.return_value = None
    return ret


def test_extract_schema_with_short_buffer():
    assert extract_schema(NonEmptyMessage(b"", partition=1)) is None


def test_handle_event_messages():
    msg0 = make_message(FRAME_METADATA)
    msg1 = make_message(ONE_EVENT)
    msg2 = make_message(ONE_EVENT)
    msg3 = error_message()
    msg4 = make_message(None)

    data = Data()
    handle_event_topic_messages([msg0, msg1, msg2, msg3, msg4], data)

    assert data.total_events == 2


def test_handle_ev44():
    data = Data(frame_metadata={1: FrameMetaData(period=0, proton_charge=1.23, vetoes=0)})
    handle_ev44(data, NonEmptyMessage(ONE_EVENT, partition=1))

    assert data.total_events == 1
    assert data.largest_kafka_timestamp == 1234
    assert data.most_recent_kafka_timestamp == 1234
    assert data.total_event_messages == 1
    assert data.event_processing_lag == pytest.approx(time.time() - 1234, abs=2)


def test_handle_ev44_without_metadata():
    data = Data()
    handle_ev44(data, NonEmptyMessage(ONE_EVENT, partition=1))
    assert data.total_events == 0


def test_handle_ev44_with_invalid_period_number():
    data = Data(frame_metadata={1: FrameMetaData(period=987654321, proton_charge=1.23, vetoes=0)})
    handle_ev44(
        data,
        NonEmptyMessage(
            serialise_ev44(
                source_name="",
                message_id=0,
                reference_time=[1_234_000_000_000],
                reference_time_index=[0],
                pixel_id=[0],
                time_of_flight=[0],
            ),
            partition=1,
        ),
    )

    # Event not counted or histogrammed
    assert data.total_events == 0
    assert data.spectra.sum() == 0


def test_handle_vetoed_ev44():
    data = Data(
        frame_metadata={1: FrameMetaData(period=0, proton_charge=1.23, vetoes=0xFFFF)}, veto_mask=1
    )
    handle_ev44(data, NonEmptyMessage(ONE_EVENT, partition=1))

    assert data.total_event_messages == 1
    assert data.total_events == 0
    assert data.spectra.sum() == 0


def test_handle_pu00_with_invalid_period_number():
    data = Data()
    handle_pu00(
        data,
        NonEmptyMessage(
            serialise_pu00(
                source_name="",
                message_id=0,
                timestamp_ns=1234_000_000_000,
                period_number=987654321,
                proton_charge=1.23,
                vetos=0,
            ),
            partition=1,
        ),
    )

    # Good/raw frame gets counted normally...
    assert data.raw_frames == 1
    assert data.good_frames == 1
    assert data.raw_uah == pytest.approx(1.23)
    assert data.good_uah == pytest.approx(1.23)

    # But not into any per-period array
    assert data.good_uah_pd.sum() == pytest.approx(0)
    assert data.raw_uah_pd.sum() == pytest.approx(0)


def test_handle_vetoed_pu00():
    data = Data(veto_mask=1)
    handle_pu00(
        data,
        NonEmptyMessage(
            value=serialise_pu00(
                source_name="",
                message_id=0,
                timestamp_ns=1234_000_000_000,
                period_number=0,
                proton_charge=1.23,
                vetos=0xFFFF,
            ),
            partition=1,
        ),
    )

    assert data.raw_frames == 1
    assert data.good_frames == 0
    assert data.raw_uah == pytest.approx(1.23)
    assert data.good_uah == pytest.approx(0)

    assert data.raw_uah_pd.sum() == pytest.approx(1.23)
    assert data.good_uah_pd.sum() == pytest.approx(0)


def test_handle_invalid_pu00():
    msg = NonEmptyMessage(b"\0\0\0\0\0\0\0\0", partition=1)
    handle_pu00(Data(), msg)


def test_handle_runinfo_msg():
    data = Data()

    msg1 = make_message(RUN_START)
    msg2 = make_message(RUN_STOP)
    msg3 = error_message()
    msg4 = make_message(None)

    handle_run_info_messages([msg1, msg2, msg3, msg4], data, MagicMock())

    assert data.start_time == 1234
    assert data.stop_time == 1234
    assert not data.running


@pytest.mark.parametrize(
    ("run_start", "expected_periods"),
    [(RUN_START, 1), (RUN_START_NO_SPECMAP, 1), (RUN_START_13_PERIODS, 13)],
)
def test_handle_pl72(run_start: bytes, expected_periods: int):
    data = Data(
        total_events=5,
        total_event_messages=5,
        total_event_megabytes=5,
        largest_kafka_timestamp=54321,
        most_recent_kafka_timestamp=54321,
        start_time=54321,
    )
    event_consumer = MagicMock()

    # Check we handle multiple runstarts in a row...
    handle_pl72(data, NonEmptyMessage(run_start, partition=1), event_consumer)
    handle_pl72(data, NonEmptyMessage(run_start, partition=1), event_consumer)

    assert data.total_events == 0
    assert data.total_event_messages == 0
    assert data.total_event_megabytes == 0
    assert data.largest_kafka_timestamp == 1234
    assert data.most_recent_kafka_timestamp == 1234
    assert data.start_time == 1234
    assert data.running
    assert data.num_periods == expected_periods


def test_handle_6s4t():
    data = Data(stop_time=54321)
    handle_6s4t(data, NonEmptyMessage(RUN_STOP, partition=1))
    assert data.stop_time == 1234
    assert not data.running


def test_handle_invalid_msg_ignored():
    msg = MagicMock(spec=Message)
    msg.error.return_value = None
    msg.value.return_value = INVALID_MSG
    msg.partition.return_value = 1

    # Should not crash - messages ignored silently if unrecognised
    handle_event_topic_messages([msg], Data())
    handle_run_info_messages([msg], Data(), MagicMock())
    handle_veto_config_messages([msg], Data())


def test_handle_invalid_ev44():
    data = Data()
    handle_ev44(data, NonEmptyMessage(b"\1\2\3\4" + b"ev44", partition=1))


def test_handle_invalid_6s4t():
    data = Data()
    handle_6s4t(data, NonEmptyMessage(b"\1\2\3\4" + b"pl72", partition=1))


def test_handle_invalid_pl72():
    data = Data()
    handle_pl72(data, NonEmptyMessage(b"\1\2\3\4" + b"pl72", partition=1), MagicMock())


def test_handle_invalid_vc00():
    data = Data()
    handle_veto_config_msg(data, NonEmptyMessage(b"\1\2\3\4" + b"vc00", partition=1))


def test_handle_vc00():
    final_expected_names = [str(i).encode() for i in range(32)]
    msg1 = make_message(
        serialise_vc00(
            vetoes=0x1234,
            veto_names=[str(i).encode() for i in range(1, 33)],
            timestamp_ns=1787582841041147625,
        )
    )
    msg2 = make_message(
        serialise_vc00(
            vetoes=0x4321, veto_names=final_expected_names, timestamp_ns=1787582841041147626
        )
    )
    msg3 = error_message()
    msg4 = make_message(None)

    data = Data()
    handle_veto_config_messages([msg1, msg2, msg3, msg4], data)
    assert data.veto_names_array.tolist() == [i.decode() for i in final_expected_names]
    assert data.veto_mask == 0x4321
