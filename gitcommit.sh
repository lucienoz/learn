#!/bin/bash

git add *.md *.sh *.jpg *.png *.drawio *.xmind
git commit -m "$1"
git push -u gitee "master"
