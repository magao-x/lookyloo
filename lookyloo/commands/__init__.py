"""Options shared by the lookyloo commands."""


def add_flat_argument(parser):
    """Select the legacy archive layout for all input roots."""
    parser.add_argument(
        "--flat",
        action="store_true",
        help="Read images from rawimages/<camera>/ and all devices' files directly from telem/ and logs/.",
    )
