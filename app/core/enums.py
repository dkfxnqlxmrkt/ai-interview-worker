"""계약에 나오는 코드값 (contracts.md 1장 공통 값)."""

from enum import StrEnum


class Occupation(StrEnum):
    BM = "BM"
    SM = "SM"
    PS = "PS"
    RND = "RND"
    ICT = "ICT"
    ARD = "ARD"
    MM = "MM"


class Experience(StrEnum):
    NEW = "NEW"
    EXPERIENCED = "EXPERIENCED"


class QuestionType(StrEnum):
    MAIN = "MAIN"
    FOLLOW_UP = "FOLLOW_UP"
