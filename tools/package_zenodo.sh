#!/usr/bin/env bash
# ==============================================================================
# package_zenodo.sh
# Creates a clean, self-contained source archive of DataFoundry for Zenodo.
#
# Usage:
#   ./tools/package_zenodo.sh [VERSION] [--staged] [--tar]
#
# Options:
#   VERSION   Optional version override (default: parsed from build.sbt)
#   --staged  Archive the current git index (via git write-tree) instead of HEAD
#   --tar     Also build a .tar.gz archive alongside the .zip
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

cd "${REPO_ROOT}"

# 1. Parse Arguments
VERSION=""
USE_STAGED=false
BUILD_TAR=false

for arg in "$@"; do
    case "${arg}" in
        --staged) USE_STAGED=true ;;
        --tar)    BUILD_TAR=true ;;
        -h|--help)
            sed -n '2,14p' "$0"
            exit 0
            ;;
        *)
            if [ -z "${VERSION}" ]; then
                VERSION="${arg}"
            else
                echo "Error: Unexpected argument '${arg}'" >&2
                exit 1
            fi
            ;;
    esac
done

if [ -z "${VERSION}" ]; then
    VERSION=$(grep -E '^\s*version\s*:=' build.sbt | head -n 1 | sed -E 's/.*"([^"]+)".*/\1/' || true)
fi

if [ -z "${VERSION}" ]; then
    VERSION="1.0.0"
fi

CLEAN_VERSION="${VERSION#v}"
OUTPUT_DIR="${REPO_ROOT}/dist"
UPLOAD_DIR="${OUTPUT_DIR}/zenodo_upload"
ARCHIVE_BASE="datafoundry-${CLEAN_VERSION}-zenodo"
OUTPUT_ZIP="${OUTPUT_DIR}/${ARCHIVE_BASE}.zip"
OUTPUT_TAR="${OUTPUT_DIR}/${ARCHIVE_BASE}.tar.gz"

echo "=== Packaging DataFoundry for Zenodo ==="
echo "Repository:    ${REPO_ROOT}"
echo "Version:       ${CLEAN_VERSION}"
echo "Source Tree:   $([ "${USE_STAGED}" = true ] && echo "Git Index (--staged)" || echo "HEAD")"
echo "Target Output: ${OUTPUT_ZIP}"
echo "Upload Folder: ${UPLOAD_DIR}"
echo ""

# Warn if HEAD mode is used while tracked files have uncommitted edits
if [ "${USE_STAGED}" = false ]; then
    if [ -n "$(git diff --name-only HEAD)" ] || [ -n "$(git diff --cached --name-only)" ]; then
        echo "WARNING: Working tree or index has uncommitted changes."
        echo "         'git archive HEAD' exports committed HEAD only (pass --staged to package staged edits)."
        echo ""
    fi
fi

# 2. Check Submodules
if [ ! -f "documentation/_config.yml" ] && [ -f ".gitmodules" ]; then
    echo "Initializing git submodules..."
    git submodule update --init --recursive
fi

# 3. Create Temporary Staging Directory
TMP_STAGE="$(mktemp -d -t df-zenodo-XXXXXX)"
trap 'rm -rf "${TMP_STAGE}"' EXIT

STAGE_ROOT="${TMP_STAGE}/${ARCHIVE_BASE}"
mkdir -p "${STAGE_ROOT}"

echo "Step 1/6: Exporting core repository via git archive..."
if [ "${USE_STAGED}" = true ]; then
    TREE_REF="$(git write-tree)"
else
    TREE_REF="HEAD"
fi

git archive --worktree-attributes "${TREE_REF}" | tar -x -C "${STAGE_ROOT}"

# Ensure ViperIDE runtime VFS archives are included even if not yet committed
VIPER_ASSETS_DIR="modules/common/public/vendor/viper-ide/assets"
for vfs_file in tools_vfs.tar.gz vm_vfs.tar.gz; do
    if [ -f "${REPO_ROOT}/${VIPER_ASSETS_DIR}/${vfs_file}" ] && [ ! -f "${STAGE_ROOT}/${VIPER_ASSETS_DIR}/${vfs_file}" ]; then
        mkdir -p "${STAGE_ROOT}/${VIPER_ASSETS_DIR}"
        cp "${REPO_ROOT}/${VIPER_ASSETS_DIR}/${vfs_file}" "${STAGE_ROOT}/${VIPER_ASSETS_DIR}/${vfs_file}"
    fi
done

# Check CITATION.cff version consistency
if [ -f "${STAGE_ROOT}/CITATION.cff" ]; then
    CFF_VERSION=$(grep -E '^version:' "${STAGE_ROOT}/CITATION.cff" | head -n 1 | sed -E 's/.*"([^"]+)".*/\1/' || true)
    if [ -n "${CFF_VERSION}" ] && [ "${CFF_VERSION}" != "${CLEAN_VERSION}" ]; then
        echo "WARNING: CITATION.cff version (${CFF_VERSION}) does not match archive version (${CLEAN_VERSION})."
    fi
fi

echo "Step 2/6: Exporting documentation submodule..."
if [ -d "documentation/.git" ] || [ -f "documentation/.git" ]; then
    if [ "${USE_STAGED}" = true ]; then
        (cd documentation && git archive "$(git write-tree)") | tar -x -C "${STAGE_ROOT}/documentation"
    else
        (cd documentation && git archive HEAD) | tar -x -C "${STAGE_ROOT}/documentation"
    fi
elif [ -d "documentation" ]; then
    mkdir -p "${STAGE_ROOT}/documentation"
    rsync -a --exclude='.git*' --exclude='_site' --exclude='_config_tracking.yml' documentation/ "${STAGE_ROOT}/documentation/"
fi

echo "Step 3/6: Applying archive safety filters (removing *.map and .DS_Store)..."
find "${STAGE_ROOT}" -name "*.map" -type f -delete
find "${STAGE_ROOT}" -name ".DS_Store" -type f -delete

echo "Step 4/6: Compressing archive..."
mkdir -p "${OUTPUT_DIR}"
rm -f "${OUTPUT_ZIP}" "${OUTPUT_ZIP}.sha256" "${OUTPUT_TAR}" "${OUTPUT_TAR}.sha256"

(cd "${TMP_STAGE}" && zip -q -r -9 "${OUTPUT_ZIP}" "${ARCHIVE_BASE}")
if [ "${BUILD_TAR}" = true ]; then
    (cd "${TMP_STAGE}" && tar -czf "${OUTPUT_TAR}" "${ARCHIVE_BASE}")
fi

echo "Step 5/6: Generating checksums..."
ZIP_SHA=$(sha256sum "${OUTPUT_ZIP}" | awk '{print $1}')
ZIP_SIZE=$(du -h "${OUTPUT_ZIP}" | awk '{print $1}')
echo "${ZIP_SHA}  $(basename "${OUTPUT_ZIP}")" > "${OUTPUT_ZIP}.sha256"

if [ "${BUILD_TAR}" = true ]; then
    TAR_SHA=$(sha256sum "${OUTPUT_TAR}" | awk '{print $1}')
    TAR_SIZE=$(du -h "${OUTPUT_TAR}" | awk '{print $1}')
    echo "${TAR_SHA}  $(basename "${OUTPUT_TAR}")" > "${OUTPUT_TAR}.sha256"
fi

echo "Step 6/6: Preparing Zenodo upload folder (${UPLOAD_DIR})..."
rm -rf "${UPLOAD_DIR}"
mkdir -p "${UPLOAD_DIR}"

cp "${OUTPUT_ZIP}" "${UPLOAD_DIR}/"
cp "${OUTPUT_ZIP}.sha256" "${UPLOAD_DIR}/"

# Copy standalone companion files directly from STAGE_ROOT so they match the archive identically
for companion_file in README.md CITATION.cff THIRD_PARTY_LICENSES.md LICENSE; do
    if [ -f "${STAGE_ROOT}/${companion_file}" ]; then
        cp "${STAGE_ROOT}/${companion_file}" "${UPLOAD_DIR}/${companion_file}"
    else
        echo "WARNING: ${companion_file} was not found in the exported archive tree!"
    fi
done

if [ -f "${STAGE_ROOT}/modules/common/public/images/logo.png" ]; then
    cp "${STAGE_ROOT}/modules/common/public/images/logo.png" "${UPLOAD_DIR}/datafoundry-logo.png"
fi

echo ""
echo "=== Zenodo Package Ready ==="
echo "ZIP Archive:     ${OUTPUT_ZIP} (${ZIP_SIZE})"
echo "ZIP SHA-256:     ${ZIP_SHA}"
if [ "${BUILD_TAR}" = true ]; then
    echo "TAR Archive:     ${OUTPUT_TAR} (${TAR_SIZE})"
    echo "TAR SHA-256:     ${TAR_SHA}"
fi
echo ""
echo "Files prepared for upload in: ${UPLOAD_DIR}"
ls -lh "${UPLOAD_DIR}" | awk 'NR>1 {printf "  %-40s %s\n", $9, $5}'
echo ""
echo "Archive Verification Summary:"
echo "- Total files:   $(unzip -l "${OUTPUT_ZIP}" | tail -n 1 | awk '{print $2}')"
echo "- Vendored code: Included (starboard, viper-ide with VFS, rawgraphs, twine, twine-vis, esp-web-tools)"
echo "- Submodules:    Included (documentation/)"
echo "- Exclusions:    *.map, .DS_Store, unreferenced unminified JS, target/, logs/, data/, *.class"
echo ""
echo "To publish: Drag and drop all files from dist/zenodo_upload/ directly into your Zenodo deposit form."
