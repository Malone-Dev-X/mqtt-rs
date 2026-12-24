"""Validate portable source archive paths before reading or extracting them."""

from pathlib import Path, PurePosixPath

from release_packaging import PackageError


def sdist_members(archive, sdist):
    expected_root = Path(sdist).name.removesuffix('.tar.gz')
    members = []
    seen = set()
    for member in archive.getmembers():
        path = PurePosixPath(member.name)
        if (
            '\\' in member.name
            or ':' in member.name
            or path.is_absolute()
            or '..' in path.parts
            or not path.parts
            or path.parts[0] != expected_root
            or any(part.endswith((' ', '.')) for part in path.parts)
            or not (member.isfile() or member.isdir())
            or (len(path.parts) == 1 and not member.isdir())
        ):
            raise PackageError(f'{Path(sdist).name}: unsafe archive member {member.name!r}')
        # Source archives must extract without aliases on case-insensitive hosts.
        key = str(path).casefold()
        if key in seen:
            raise PackageError(f'{Path(sdist).name}: duplicate archive member {member.name!r}')
        seen.add(key)
        members.append((member, path))
    return members
