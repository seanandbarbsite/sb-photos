# sb-photos

Listing photo job for seanandbarb.com. Every hour it copies the photos of homes on the site's
home search from MLS Grid, shrinks them to 1024 px WebP, and keeps them in Cloudflare R2, served
from photos.seanandbarb.com. Photos of homes that leave the search are deleted.

This repo holds only this job. The site code, listing data and leads live elsewhere.
Keys are GitHub secrets. Run logs print counts only.
