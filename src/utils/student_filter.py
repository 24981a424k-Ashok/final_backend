import re

def student_section(title, details):
    text = f"{title or ''} {details or ''}".lower()
    text = re.sub(r"\b(?:medical|physical|eye|dental|forensic|postmortem|clinical) exam(?:ination)?s?\b"
                  r"|\b(?:hospital|icu|emergency) admissions?\b|\badmissions? of guilt\b", "", text)
    if re.search(r"\b(?:college football|college basketball|college baseball|school of fish|graduate hotel|school shooting|school bus crash)\b", text) and not re.search(r"\b(?:scholarship|admission|exam|tuition|enrollment|campus hiring)\b", text):
        return None
    sections = [
        ("Scholarships & Internships", r"scholarships?|internships?|fellowships?|student grants?|stipends?"),
        ("Exams & Results", r"exams?|examinations?|admit cards?|jee|neet|cuet|upsc|board results?|hall tickets?"),
        ("Career & Jobs", r"campus placements?|graduate recruitment|freshers?|student jobs?|career fairs?|campus hiring|apprenticeships?"),
        ("Admissions & Courses", r"admissions?|study abroad|student visas?|degree courses?|enrollment|enrolment|tuition fees"),
        ("Education & Policy", r"students?|schools?|universities|university|colleges?|education policy|syllabus|cbse|ugc|aicte|higher education")
    ]
    headline = (title or "").lower().strip()
    opportunity = r"\b(?:scholarships?|internships?|student grants?|admit cards?|tuition fees?|campus (?:placements?|hiring)|student visas?|student loans?)\b"
    if re.search(r"\b(?:arrest\w*|murder\w*|shooting|crash|accident|assault\w*|killed|sports?|football|basketball|baseball|coach|league|tournament|researchers?|scientists?|alumni|alumnus|patients?|hospital|guilt|confession|medical exam\w*|eye exam\w*|school of fish)\b", headline) and not re.search(opportunity, headline):
        return None
    education = r"\b(?:students?|pupils?|schools?|universit\w+|colleges?|campus|syllabus|curriculum|education|tuition|classes|cbse|ugc|aicte|academic|degree|learning|exams?|admissions?)\b"
    action = r"\b(?:apply|applications?|deadline|eligibility|register|registration|enrol\w*|results?|schedule|fees?|courses?|policy|holidays?|reopen\w*|closures?|closed|curriculum|syllabus|student loans?|scholarships?|internships?|admissions?|training|placements?|funding|reforms?|education|classes|timetable|counselling)\b"
    for name, pattern in sections:
        if re.search(r"\b(?:" + pattern + r")\b", headline) and re.search(r"\b(?:" + pattern + r")\b", text):
            if name == "Education & Policy" and not re.search(action, headline):
                continue
            return name
    if not (re.search(education, headline) and re.search(action, text)):
        return None
    for name, pattern in sections:
        if re.search(r"\b(?:" + pattern + r")\b", text):
            return name
    return None
