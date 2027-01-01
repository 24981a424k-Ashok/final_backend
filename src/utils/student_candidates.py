"""Stable predicate shared by the Student feed and PostgreSQL partial index."""
from sqlalchemy import or_


STUDENT_SECTIONS = ("Scholarships & Internships", "Exams & Results", "Admissions & Courses",
                    "Career & Jobs", "Education & Policy")


def student_candidates(news, *, postgres=False):
    education_terms = ("scholar", "internship", "fellowship", "stipend", "exam", "admit card",
                       "jee", "neet", "cuet", "upsc", "board result", "hall ticket", "campus",
                       "graduate", "fresher", "career fair", "apprentice", "admission", "study abroad",
                       "course", "enrol", "tuition", "student", "school", "universit", "college",
                       "education", "syllabus", "cbse", "ugc", "aicte")
    # A single PostgreSQL expression avoids estimating dozens of wildcard
    # matches on every cold request. The fixed terms contain no regex syntax.
    title = (news.title.op("~*")("|".join(education_terms)) if postgres else
             or_(*(news.title.ilike("%" + term + "%") for term in education_terms)))
    return or_(news.category.in_(STUDENT_SECTIONS), news.category.ilike("%education%"), news.category.ilike("%student%"),
               news.sub_category.ilike("%student%"), title)
