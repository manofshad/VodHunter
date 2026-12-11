class VideoMutationError(Exception):
    pass


class VideoNotFoundError(VideoMutationError):
    pass


class VideoOwnerMismatchError(VideoMutationError):
    pass


class InvalidVideoStateTransitionError(VideoMutationError):
    def __init__(self, current_status: str):
        self.current_status = str(current_status)
        super().__init__(f"Cannot apply requested transition from status '{self.current_status}'")
