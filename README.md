# amitdey1987.github.io

A simple blog built with Jekyll and hosted on GitHub Pages.

## Writing a new post

1. Add a file to `_posts/` named `YYYY-MM-DD-short-title.md`, e.g. `_posts/2027-01-05-learning-rust.md`.
2. Start it with front matter, then write in Markdown:

   ```markdown
   ---
   title: Learning Rust
   tags: [rust, programming]
   ---

   Your post goes here. The first paragraph is used as the excerpt on the home page.
   ```

3. Commit and push to `main`. GitHub Pages rebuilds the site in a minute or two.

Tips:
- Tags are case-sensitive: `Rust` and `rust` are different tags. Stick to lowercase.
- Tags with spaces work (`tags: [machine learning]`), but single words or hyphens are tidier.
- Put images in `assets/images/` and reference them as `![alt](/assets/images/pic.png)`.
- A post dated in the future won't show up until that date (and a rebuild).

## Filtering by tag

- Home page: click a tag to filter the list; the URL becomes `/?tag=rust`, which you can share.
- `/tags/` lists every tag with its posts.

## Preview locally (optional)

```bash
gem install jekyll
jekyll serve
```

Then open http://localhost:4000.
