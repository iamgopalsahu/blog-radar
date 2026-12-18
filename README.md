# Blog Radar
A static site that shows new posts from every blog in
[Engineering-Blogs-Masterlist](https://github.com/iamgopalsahu/Engineering-Blogs-Masterlist).
A GitHub Action runs daily, finds each blog's RSS/Atom feed, and republishes the site on GitHub Pages.

Setup: Settings → Pages → Source: **GitHub Actions**, then run the "Refresh and deploy" workflow once.
Read/saved state is kept in your browser (localStorage). Blogs with no discoverable feed are listed at the bottom of the page.
