"""Options shared by the lookyloo commands."""


def add_flat_argument(parser):
    """Select legacy device directories for all input roots."""
    parser.add_argument(
        "--flat",
        action="store_true",
        help="Read images, telemetry and logs directly from device directories without date subdirectories.",
    )
